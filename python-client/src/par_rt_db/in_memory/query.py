"""Query engine for the in-memory harness (mirrors
``rust-client/src/in_memory/query.rs``): the ``run_query`` dispatcher, the
per-terminal executors, and the search/cursor/aggregate helpers they share.
``run_query`` is a thin dispatcher — ``_check_query_combinations``,
``_prepare_scan``, ``_fetch_filtered_rows``, ``_sort_filtered_rows``, then
one executor per terminal — with a ``fields`` projection validated up front
(:func:`_validate_projection`) and applied to each doc-bearing terminal's
result (:func:`_project_doc`/:func:`_project_docs`) at the dispatcher's seam,
mirroring the server's single ``execute_query`` tail."""

from __future__ import annotations

import html
import json
import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from functools import cache, cmp_to_key
from importlib import resources
from pathlib import Path
from typing import TYPE_CHECKING, Any

from ..cursor import decode_cursor, encode_cursor
from ..errors import ErrorCode, RtDbError
from ..query import Query
from ..schema import (
    IndexDef,
    TableDef,
    _FArray,
    _FOptional,
)
from ..wire import (
    AggregateOp,
)
from .store import (
    _INT64,
    _NUMBER,
    _TEXT,
    MAX_TAKE,
    StoredRow,
    _coerce_index_value,
    _compare_index_values,
    _index_column_type,
    _is_live,
    _merge_doc,
    _parse_i64,
    _pg_for_field,
    _PgType,
    _require_index,
    _to_float,
)
from .validate import _eval_filter_expr, _field_type_tag, _validate_filter

if TYPE_CHECKING:
    from .store import _InMemoryStoreCore as _Core
else:
    _Core = object

# SEC-007: hard ceiling on search query text, in UTF-8 bytes. Mirrors server
# `query/search.rs::MAX_SEARCH_QUERY_BYTES`.
MAX_SEARCH_QUERY_BYTES = 4096


#: Package-relative location the wheel's ``force-include`` (see
#: ``pyproject.toml``) copies ``wire-corpus/query-combinations.json`` to, so an
#: installed package can load it via :mod:`importlib.resources` without a
#: duplicated copy drifting from the canonical file.
_RULE_TABLE_RESOURCE = "_data/query-combinations.json"


@cache
def _load_combination_rules() -> list[dict[str, Any]]:
    """Load ``wire-corpus/query-combinations.json``'s ``rules`` array (ENH-028):
    the clause-combination table shared by the server and all four client
    in-memory engines. Preserves array order — :func:`_evaluate_combinations`
    returns the first matching rule, and rule order is significant where two
    rules could both fire (e.g. a query hitting both the ``terminal-exclusive``
    clique and a more specific pairwise rule).

    Tries the package data copy first (installed wheel; see
    ``_RULE_TABLE_RESOURCE``), falling back to the monorepo-relative path
    (editable/dev install, where the wheel's ``force-include`` never ran)."""
    try:
        text = resources.files("par_rt_db").joinpath(_RULE_TABLE_RESOURCE).read_text()
    except FileNotFoundError:
        repo_root = Path(__file__).resolve().parents[4]
        text = (repo_root / "wire-corpus" / "query-combinations.json").read_text()
    table: dict[str, Any] = json.loads(text)
    rules: list[dict[str, Any]] = table["rules"]
    return rules


def _query_clauses(q: Query) -> set[str]:
    """The set of clause names (matching ``wire-corpus/query-combinations.json``'s
    ``clauses``) present on ``q``, for :func:`_evaluate_combinations`. ``get`` is
    always absent here — :meth:`_QueryEngine.run_query` dispatches ``get``
    queries through :meth:`_QueryEngine._execute_get_terminal` before
    :func:`_check_query_combinations` ever runs — but is still derived
    generically rather than hardcoded out, so the mapping stays a faithful
    mirror of the table's clause list."""
    clauses = {
        "index": q.index is not None,
        "eq": bool(q.eq),
        "gt": q.gt is not None,
        "gte": q.gte is not None,
        "lt": q.lt is not None,
        "lte": q.lte is not None,
        "order": q.order is not None,
        "take": q.take is not None,
        "unique": bool(q.unique),
        "first": bool(q.first),
        "count": bool(q.count),
        "distinct": bool(q.distinct),
        "aggregate": q.aggregate is not None,
        "paginate": q.paginate is not None,
        "filter": q.filter is not None,
        "search": q.search is not None,
        "vectorSearch": q.vector_search is not None,
        "hybridSearch": q.hybrid_search is not None,
        "get": q.get is not None,
        "lookups": bool(q.lookups),
    }
    return {name for name, present in clauses.items() if present}


def _evaluate_combinations(present: set[str]) -> dict[str, Any] | None:
    """Apply ``wire-corpus/query-combinations.json``'s rules, in table order,
    against a query's present-clause set: a ``forbid`` rule fails when every
    one of its clauses is present; an ``atMostOne`` rule fails when more than
    one of its clauses is present. Returns the first failing rule (its
    ``code``/``message`` are what the caller raises), or ``None`` when every
    rule passes."""
    for rule in _load_combination_rules():
        forbid = rule.get("forbid")
        if forbid is not None:
            if all(name in present for name in forbid):
                return rule
            continue
        at_most_one = rule.get("atMostOne")
        if at_most_one is not None and sum(1 for name in at_most_one if name in present) > 1:
            return rule
    return None


def _check_query_combinations(q: Query) -> None:
    """Conflicting-terminal guards: the table-driven evaluator
    (:func:`_evaluate_combinations` over ``wire-corpus/query-combinations.json``,
    ENH-028 — includes the ``gt``/``gte`` and ``lt``/``lte`` mutual-exclusion
    rules) rejects any clause combination the table forbids, then the
    take-cap check — not a combination rule, so not part of the shared table —
    applies to every remaining shape."""
    rule = _evaluate_combinations(_query_clauses(q))
    if rule is not None:
        raise RtDbError(ErrorCode(rule["code"]), rule["message"])

    if q.take is not None and q.take > MAX_TAKE:
        raise RtDbError(ErrorCode.BAD_REQUEST, f"take exceeds maximum of {MAX_TAKE}")


#: The always-included system fields a ``fields`` projection may name
#: explicitly (accepted no-ops — ``_``-prefixed keys are kept unconditionally
#: by :func:`_project_doc` anyway). Mirrors the server's
#: ``validate_projection`` ``SYSTEM_FIELDS``.
_PROJECTION_SYSTEM_FIELDS = ("_id", "_creationTime", "_version")


def _validate_projection(
    table_def: TableDef, fields: list[str], lookup_aliases: list[str] | None = None
) -> None:
    """Validate a ``Query.fields`` projection against the table: every name
    must be a declared field, one of the system fields (``_id``/
    ``_creationTime``/``_version`` — always included, so listing them is an
    allowed no-op), or a lookup alias (admitted only when the query carries
    lookups — aliases are synthetic result fields, the same class as
    ``_searchSnippet``). Anything else — including typo'd system names and other
    ``_``-prefixed names — is ``BAD_REQUEST`` at query time, the same gate the
    server's compile-time ``validate_lookups``-admitted alias list feeds.
    ``[]`` (system fields only) validates trivially."""
    for name in fields:
        if name in _PROJECTION_SYSTEM_FIELDS or name in table_def.fields:
            continue
        if lookup_aliases is not None and name in lookup_aliases:
            continue
        raise RtDbError(ErrorCode.BAD_REQUEST, f"unknown projection field '{name}'")


#: At most 4 lookups per query; a fifth is ``BAD_REQUEST``. Mirrors server
#: ``query::lookup``'s ``MAX_LOOKUPS``.
_MAX_LOOKUPS = 4
#: Hard max of a ``LookupSpec.cap``; above is ``BAD_REQUEST`` at compile time.
_MAX_LOOKUP_CAP = 1000
#: Default per-parent joined-row cap for an id-ARRAY lookup.
_DEFAULT_LOOKUP_CAP = 100
#: Ceiling on total joined rows per execution; truncation proceeds in
#: parent-result order.
_MAX_JOINED_ROWS = 8192


def _validate_lookups(q: Query, table_for: Callable[[str], TableDef]) -> list[str]:
    """Compile-time lookup validation (mirrors server ``validate_lookups`` and
    the ts reference port ``validateLookups``): unknown lookup table →
    ``NOT_FOUND``; field not declared or not ``Id``/``Optional<Id>``/
    ``Array<Id>`` → ``BAD_REQUEST``; declared ``Id.table`` ≠ lookup ``table``
    → ``BAD_REQUEST``; ``as`` collisions (declared field, ``_``-prefixed name,
    another alias) → ``BAD_REQUEST``; ``cap`` > 1000 → ``BAD_REQUEST``; more
    than 4 lookups → ``BAD_REQUEST``. Returns the aliases the projection gate
    admits."""
    if not q.lookups:
        return []
    if len(q.lookups) > _MAX_LOOKUPS:
        raise RtDbError(ErrorCode.BAD_REQUEST, f"at most {_MAX_LOOKUPS} lookups per query")
    parent_def = table_for(q.table)
    aliases: list[str] = []
    for lk in q.lookups:
        table_for(lk.table)
        ty = parent_def.fields.get(lk.field)
        if ty is None:
            raise RtDbError(
                ErrorCode.BAD_REQUEST,
                f"lookup field '{lk.field}' is not declared on table '{q.table}'",
            )
        if ty.type == "optional":
            inner = ty.inner
        elif ty.type == "array":
            inner = ty.element
        else:
            inner = ty
        if inner.type != "id":
            raise RtDbError(
                ErrorCode.BAD_REQUEST,
                f"lookup field '{lk.field}' must be declared Id, Optional<Id>, or Array<Id>",
            )
        if inner.table != lk.table:
            raise RtDbError(
                ErrorCode.BAD_REQUEST,
                f"lookup field '{lk.field}' declares Id table '{inner.table}' "
                f"but the lookup names '{lk.table}'",
            )
        if lk.as_.startswith("_"):
            raise RtDbError(
                ErrorCode.BAD_REQUEST, f"lookup alias '{lk.as_}' must not start with '_'"
            )
        if lk.as_ in parent_def.fields:
            raise RtDbError(
                ErrorCode.BAD_REQUEST, f"lookup alias '{lk.as_}' collides with a declared field"
            )
        if lk.as_ in aliases:
            raise RtDbError(
                ErrorCode.BAD_REQUEST,
                f"lookup alias '{lk.as_}' collides with another lookup alias",
            )
        if lk.cap is not None and lk.cap > _MAX_LOOKUP_CAP:
            raise RtDbError(
                ErrorCode.BAD_REQUEST, f"lookup cap exceeds maximum of {_MAX_LOOKUP_CAP}"
            )
        aliases.append(lk.as_)
    return aliases


def _is_array_lookup(parent_def: TableDef, field: str) -> bool:
    """Whether the lookup's declared field type makes it array-form. Validation
    has already pinned the field to one of the three accepted shapes."""
    ty = parent_def.fields.get(field)
    if ty is None:
        return False
    if isinstance(ty, _FOptional):
        ty = ty.inner
    return isinstance(ty, _FArray)


def _expand_lookups(
    result: Any,
    q: Query,
    table_for: Callable[[str], TableDef],
    rows_for: Callable[[str], dict[str, dict[str, Any]]],
) -> Any:
    """Execute-time lookup expansion (mirrors server ``expand_lookups`` and the
    ts reference port ``expandLookups``): per lookup, collect the distinct ids
    across the result docs, fetch the visible child rows once (FM-33: stamped
    rows are invisible), then fan out in memory — declared id-array order,
    dangling ids dropped, ``cap`` truncation, and a deterministic
    ``MAX_JOINED_ROWS`` ceiling in parent-result order. The in-memory harness
    models no principal, so joined rows carry no per-row authorization
    predicates (the server appends them to its batched fetch).

    Doc references are routed by the query's terminal (never sniffed from the
    value): a ``paginate`` page envelope's ``docs``, nothing for the doc-less
    ``count``/``distinct``/``aggregate`` terminals, the single doc of
    ``get``/``unique``/``first``, and the docs list of the collect/search
    family. Mutating docs in place keeps result identity, so the caller's
    object changes."""
    if q.paginate is not None and isinstance(result, dict) and isinstance(result.get("docs"), list):
        docs = result["docs"]
    elif q.count or q.distinct or q.aggregate is not None:
        docs = []
    elif q.get is not None or q.unique or q.first:
        docs = [result] if isinstance(result, dict) else []
    else:
        docs = list(result) if isinstance(result, list) else []
    parent_def = table_for(q.table)
    budget = _MAX_JOINED_ROWS
    for lk in q.lookups or []:
        table_for(lk.table)
        array_form = _is_array_lookup(parent_def, lk.field)
        # Distinct ids across the result set, first-seen order.
        ids: list[str] = []
        seen: set[str] = set()
        for doc in docs:
            v = doc.get(lk.field)
            if isinstance(v, str):
                if v not in seen:
                    seen.add(v)
                    ids.append(v)
            elif isinstance(v, list):
                for id_ in v:
                    if isinstance(id_, str) and id_ not in seen:
                        seen.add(id_)
                        ids.append(id_)
        # One in-memory fetch: live (non-stamped) child rows by id.
        child_rows = rows_for(lk.table)
        fetched = {id_: child_rows[id_] for id_ in ids if id_ in child_rows}
        cap = lk.cap if lk.cap is not None else _DEFAULT_LOOKUP_CAP
        for doc in docs:
            v = doc.get(lk.field)
            if isinstance(v, str):
                joined = fetched.get(v) if budget > 0 else None
                if joined is not None:
                    budget -= 1
                doc[lk.as_] = joined if joined is not None else None
            elif isinstance(v, list):
                out: list[dict[str, Any]] = []
                for id_ in v:
                    if len(out) >= cap or budget == 0:
                        break
                    if isinstance(id_, str):
                        joined = fetched.get(id_)
                        if joined is not None:
                            out.append(joined)
                            budget -= 1
                doc[lk.as_] = out
            else:
                doc[lk.as_] = [] if array_form else None
    return result


def _project_doc(doc: dict[str, Any] | None, fields: list[str] | None) -> dict[str, Any] | None:
    """Apply a ``Query.fields`` projection to one result doc: the doc keeps
    exactly its ``_``-prefixed keys (the system fields plus synthetic result
    fields like ``_searchSnippet`` — user fields can never be ``_``-prefixed)
    and the listed user fields; every other user field is dropped. Insertion
    order is preserved (Python dicts keep it), so the canonical form stays
    stable across subscription re-runs. No-op when ``fields`` is ``None``
    (full docs) or ``doc`` is ``None`` (a get/first/unique miss)."""
    if fields is None or doc is None:
        return doc
    return {k: v for k, v in doc.items() if k.startswith("_") or k in fields}


def _project_docs(docs: list[dict[str, Any]], fields: list[str] | None) -> list[dict[str, Any]]:
    """Apply a ``Query.fields`` projection to every doc of a docs list (the
    collect / search / vectorSearch / hybridSearch results and a paginate
    page's docs). See :func:`_project_doc`; no-op when ``fields`` is ``None``."""
    if fields is None:
        return docs
    out: list[dict[str, Any]] = []
    for doc in docs:
        projected = _project_doc(doc, fields)
        assert projected is not None  # docs lists never carry a None member
        out.append(projected)
    return out


def _project_ranked_result(result: Any, fields: list[str] | None) -> Any:
    """Apply a ``Query.fields`` projection to a ranked terminal's result, which
    is a plain docs list or — when the query also carried ``paginate``
    (ENH-030) — a ``{"docs": [...], "nextCursor"?}`` page. Mirrors the seam
    :meth:`_QueryEngine.run_query` applies to the btree ``paginate`` branch:
    the cursor is minted from the unprojected row inside the terminal, so a
    projected page still paginates."""
    if isinstance(result, dict):
        if fields is not None:
            result["docs"] = _project_docs(result["docs"], fields)
        return result
    return _project_docs(result, fields)


@dataclass
class _ScanPlan:
    """Everything the row scan needs besides the query itself: the resolved
    index, the type-checked eq prefix, and the coerced range bounds. Produced
    once by ``_prepare_scan``, consumed by ``_fetch_filtered_rows`` /
    ``_sort_filtered_rows`` / ``_execute_paginate_terminal``."""

    index_def: IndexDef | None
    typed_eq: list[Any]
    range_field: str | None
    range_pg: _PgType
    gt: Any
    gte: Any
    lt: Any
    lte: Any


def _prepare_scan(q: Query, table_def: TableDef, eq: list[Any], has_range: bool) -> _ScanPlan:
    """Index resolution, eq-prefix binding, range-bound coercion, and one-time
    filter validation — everything the row scan needs before touching a row."""
    # Resolve index — required for `eq` and for any range bound.
    index_def: IndexDef | None = None
    if q.index is not None:
        index_def = _require_index(table_def, q.index)
        # A vector index has no column to order or filter by.
        if index_def.vector is not None:
            raise RtDbError(
                ErrorCode.BAD_REQUEST,
                f"index {index_def.name} is a vector index; use vectorSearch",
            )
    elif eq:
        raise RtDbError(ErrorCode.BAD_REQUEST, "eq requires an index")

    # eq-arity check.
    if index_def is not None and len(eq) > len(index_def.fields):
        raise RtDbError(
            ErrorCode.BAD_REQUEST,
            f"index '{index_def.name}' expects at most {len(index_def.fields)} "
            f"eq value(s), got {len(eq)}",
        )

    # Type-check each eq prefix bind positionally.
    typed_eq: list[Any] = []
    if index_def is not None:
        for i, value in enumerate(eq):
            typed_eq.append(_coerce_index_value(table_def, index_def.fields[i], value))

    # Range bounds apply to the next index field after the eq prefix.
    range_field: str | None = None
    if has_range:
        if index_def is None:
            raise RtDbError(ErrorCode.BAD_REQUEST, "range bound requires an index")
        if len(eq) >= len(index_def.fields):
            raise RtDbError(
                ErrorCode.BAD_REQUEST,
                "range bound requires a remaining index field after eq",
            )
        range_field = index_def.fields[len(eq)]
    range_pg = _TEXT
    if range_field is not None:
        range_field_ty = table_def.fields.get(range_field)
        if range_field_ty is not None:
            try:
                range_pg = _index_column_type(range_field_ty).pg
            except RtDbError:
                range_pg = _TEXT
    gt = (
        _coerce_index_value(table_def, range_field, q.gt)
        if q.gt is not None and range_field
        else None
    )
    gte = (
        _coerce_index_value(table_def, range_field, q.gte)
        if q.gte is not None and range_field
        else None
    )
    lt = (
        _coerce_index_value(table_def, range_field, q.lt)
        if q.lt is not None and range_field
        else None
    )
    lte = (
        _coerce_index_value(table_def, range_field, q.lte)
        if q.lte is not None and range_field
        else None
    )

    # Compile the filter against the table's declared fields once up front.
    if q.filter is not None:
        _validate_filter(q.filter, table_def)
    return _ScanPlan(
        index_def=index_def,
        typed_eq=typed_eq,
        range_field=range_field,
        range_pg=range_pg,
        gt=gt,
        gte=gte,
        lt=lt,
        lte=lte,
    )


def _sort_filtered_rows(
    filtered: list[StoredRow],
    table_def: TableDef,
    index_def: IndexDef | None,
    typed_eq: list[Any],
    direction: str,
) -> None:
    """Sorts the filtered set in place by the shared sort columns (unbound
    index fields after the eq prefix, then ``_creationTime``, then ``_id``) in
    direction ``direction``. The unique id tiebreaker makes the order total."""
    unbound_fields: list[str] = index_def.fields[len(typed_eq) :] if index_def is not None else []
    sort_field_pgs: list[_PgType] = [_pg_for_field(table_def, f) for f in unbound_fields]

    def cmp(a: StoredRow, b: StoredRow) -> int:
        for i, fld in enumerate(unbound_fields):
            av = a.doc.get(fld)
            bv = b.doc.get(fld)
            c = _compare_index_values(av, bv, sort_field_pgs[i])
            if c != 0:
                return _dir_order(c, direction)
        c = (a.created_at > b.created_at) - (a.created_at < b.created_at)
        if c != 0:
            return _dir_order(c, direction)
        return _dir_order((a.id > b.id) - (a.id < b.id), direction)

    filtered.sort(key=cmp_to_key(cmp))


def _is_number(value: Any) -> bool:
    """``True`` iff ``value`` is a JSON number (booleans excluded)."""
    return isinstance(value, float | int) and not isinstance(value, bool)


def _finish_groups(
    agg: Any,
    rows: list[dict[str, Any]],
    operations: dict[str, Any],
    agg_pg: _PgType,
    grouped: bool,
) -> Any:
    """Finish a grouped aggregate: validate and apply ``having`` (dropping
    failing groups BEFORE the cap), then cap at ``MAX_TAKE``. A capped result is
    ``{"groups": [...], "truncated": True}``; an under-cap one stays the bare
    list. Mirrors the server's ``HAVING`` + ``LIMIT MAX_TAKE + 1``. ``having``
    on an ungrouped spec is BAD_REQUEST (``grouped`` False, ``rows`` empty).
    """
    having = agg.having
    if having is not None:
        if not grouped:
            raise RtDbError(ErrorCode.BAD_REQUEST, "aggregate having requires groupBy")
        if not having:
            raise RtDbError(ErrorCode.BAD_REQUEST, "aggregate having must not be empty")
        for name, cmp in having.items():
            if name not in operations:
                raise RtDbError(
                    ErrorCode.BAD_REQUEST,
                    f"aggregate having references unknown aggregate '{name}'",
                )
            if all(getattr(cmp, b) is None for b in _HAVING_BOUNDS):
                raise RtDbError(
                    ErrorCode.BAD_REQUEST, f"aggregate having '{name}' needs at least one bound"
                )
            if operations[name] != AggregateOp.COUNT and agg_pg not in (_NUMBER, _INT64):
                raise RtDbError(
                    ErrorCode.BAD_REQUEST,
                    f"aggregate having '{name}' requires a numeric aggregate",
                )

        def keeps(row: dict[str, Any]) -> bool:
            for name, cmp in having.items():
                cell = row["values"][name] if "values" in row else row["value"]
                if isinstance(cell, bool) or not isinstance(cell, (int, float, str)):
                    return False
                try:
                    num = float(cell)
                except ValueError:
                    return False
                if not _having_matches(cmp, num):
                    return False
            return True

        rows = [row for row in rows if keeps(row)]
    if len(rows) > MAX_TAKE:
        return {"groups": rows[:MAX_TAKE], "truncated": True}
    return rows


_HAVING_BOUNDS = ("eq", "ne", "gt", "gte", "lt", "lte")


def _having_matches(cmp: Any, num: float) -> bool:
    return (
        (cmp.eq is None or num == cmp.eq)
        and (cmp.ne is None or num != cmp.ne)
        and (cmp.gt is None or num > cmp.gt)
        and (cmp.gte is None or num >= cmp.gte)
        and (cmp.lt is None or num < cmp.lt)
        and (cmp.lte is None or num <= cmp.lte)
    )


def _apply_aggregate(op: str, values: list[Any], pg: _PgType) -> Any:
    """Apply one aggregate op over a non-empty list of non-null values, mirroring
    the server's SQL semantics and the TS/Rust harnesses. SUM over an int64
    field and MIN/MAX over any int64 field project the exact decimal string —
    the int64 wire convention the server casts to (``OP("col")::text``), exact
    past 2^53 where a JSON number is an IEEE-754 double. AVG reduces
    numerically (a fractional mean has no int64 representation — documented
    f64 form); MIN/MAX pick the smallest/largest per
    :func:`_compare_index_values`, so a string field's extremes match Postgres
    lexicographic ordering. A float8 SUM/AVG whose result is not a finite
    double raises BAD_REQUEST "value out of range" — the server maps Postgres
    22003 there (RT-014, ``server/src/error.rs``). Only called on non-empty
    input — the caller maps an empty set to ``None``."""
    if op == AggregateOp.SUM and pg == _INT64:
        # Python ints are arbitrary precision, so the exact sum needs no
        # widened accumulator — str() emits the same decimal digits the
        # server's numeric produces.
        return str(sum(_parse_i64(v) for v in values))
    if op in (AggregateOp.SUM, AggregateOp.AVG):
        nums = [_to_numeric(v, pg) for v in values]
        total = sum(nums)
        result = total / len(values) if op == AggregateOp.AVG else total
        if isinstance(result, float) and not math.isfinite(result):
            # RT-014: a float8 sum/avg whose result is not a finite double
            # fails on the server (Postgres 22003 -> BAD_REQUEST "value out of
            # range") — mirror that instead of shipping Infinity.
            raise RtDbError(ErrorCode.BAD_REQUEST, "value out of range")
        return result
    want_min = op == AggregateOp.MIN
    best = values[0]
    for v in values[1:]:
        c = _compare_index_values(v, best, pg)
        if c < 0 if want_min else c > 0:
            best = v
    return best


def _to_numeric(v: Any, pg: _PgType) -> float | int:
    """Reduce one index value to a number for SUM/AVG. ``_INT64`` values are
    decimal strings on the wire -> parsed to int; ``_NUMBER`` values are floats."""
    if pg == _INT64:
        return _parse_i64(v)
    return _to_float(v)


def _dedupe_key(v: Any) -> str:
    """Canonical JSON key so equal scalars (and equal compound values) share a
    key. Distinct/group keys are always index fields (scalars), so this reduces
    to the scalar's string form in practice."""
    return json.dumps(v, sort_keys=True, separators=(",", ":"))


def _number_key(pg: _PgType, value: Any) -> Any:
    """The distinct/group key form of a value: a number column is ``float8`` on
    the server, where ``2`` and ``2.0`` (and ``-0`` and ``0``) are one value.
    Only the key is normalized; the emitted value stays the first one seen."""
    if pg == _NUMBER and isinstance(value, int | float) and not isinstance(value, bool):
        return float(value) + 0.0
    return value


def _int64_group_key(pg: _PgType, value: Any) -> Any:
    """RT-105: a grouped key over an int64 index column is a decimal STRING on
    the wire (the server projects the group column through ``::text``), in both
    the legacy ``{key,value}`` and wire-v2 ``{keys,values}`` shapes. Docs may
    hold an integral JSON number on an int64 field (validate admits both
    spellings), so numbers normalize BEFORE dedupe — the server's GROUP BY
    runs over the typed bigint column, where ``42`` and ``"42"`` are one
    group."""
    if pg == _INT64 and isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    return value


_VECTOR_SEARCH_MAX_LIMIT = 256


def _require_vector_index(table_def: TableDef, name: str) -> IndexDef:
    for index in table_def.indexes:
        if index.name == name and index.vector is not None:
            return index
    raise RtDbError(ErrorCode.BAD_REQUEST, f"vector index '{name}' not found")


def _require_dimensions(terminal: str, vector: list[float], index: IndexDef, noun: str) -> None:
    """The server's query-vector length check; ``terminal`` and ``noun`` are its
    wording."""
    assert index.vector is not None
    if len(vector) != index.vector.dimensions:
        raise RtDbError(
            ErrorCode.BAD_REQUEST,
            f"{terminal} vector length {len(vector)} != {noun} '{index.name}' "
            f"dimensions {index.vector.dimensions}",
        )


def _check_hybrid_vector(table_def: TableDef, hybrid: Any) -> None:
    if hybrid.vector_index is not None:
        index = _require_vector_index(table_def, hybrid.vector_index)
    else:
        found = next((i for i in table_def.indexes if i.vector is not None), None)
        if found is None:
            raise RtDbError(
                ErrorCode.BAD_REQUEST,
                "hybrid search requires both a search index and a vector index on the table",
            )
        index = found
    _require_dimensions("hybridSearch", hybrid.vector, index, "vector index")
    if hybrid.limit > MAX_TAKE:
        raise RtDbError(ErrorCode.BAD_REQUEST, f"hybridSearch limit exceeds maximum of {MAX_TAKE}")


def _validate_query_text(terminal: str, text: str) -> None:
    """The text checks ``search`` and ``hybridSearch`` share; ``terminal``
    opens the message."""
    if not text.strip():
        raise RtDbError(ErrorCode.BAD_REQUEST, f"{terminal} query text must not be empty")
    # SEC-007: mirrors server ``query/search.rs::MAX_SEARCH_QUERY_BYTES``.
    if len(text.encode("utf-8")) > MAX_SEARCH_QUERY_BYTES:
        raise RtDbError(
            ErrorCode.BAD_REQUEST,
            f"{terminal} query text must be at most {MAX_SEARCH_QUERY_BYTES} bytes",
        )
    # Postgres text cannot carry U+0000 (RT-012).
    if "\x00" in text:
        raise RtDbError(
            ErrorCode.BAD_REQUEST, f"{terminal} query text must not contain NUL (U+0000)"
        )


def _dir_order(o: int, direction: str) -> int:
    return o if direction == "asc" else -o


def _created_at_id_desc(a: StoredRow, b: StoredRow) -> int:
    """``created_at`` desc, then ``id`` desc — the tie-breaker pair every ranked
    terminal's ``ORDER BY`` ends with on the server, and the pair that makes a
    ranked order total (``id`` is globally unique). One definition so the
    paginated and unpaginated ranked paths cannot break ties differently."""
    c = (a.created_at < b.created_at) - (a.created_at > b.created_at)
    if c != 0:
        return c
    return (a.id < b.id) - (a.id > b.id)


def _paginate_result(
    paginate: Any,
    table_def: TableDef,
    sorted_rows: list[StoredRow],
    sort_cols: list[tuple[str, str | None]],
    col_types: list[_PgType],
    direction: str,
    ranks: Mapping[str, float] | None = None,
    make_doc: Callable[[StoredRow], dict[str, Any]] = _merge_doc,
) -> dict[str, Any]:
    """Keyset paging over an already-sorted row list: cap ``numItems`` to
    ``MAX_TAKE``, drop everything at or before the cursor, cut the page, and
    mint the next cursor from the page's LAST row only when a further row
    survived the cut.

    ``ranks`` supplies the ``"rank"`` sort column's value per row id (the
    ranked terminals' score lives beside the row, not in its doc — ENH-030);
    ``make_doc`` renders one page row (``search`` overrides it to attach
    ``_searchSnippet``). Both default to the btree ``paginate`` behavior, so
    that call site is unchanged."""
    num_items = min(int(paginate.num_items), MAX_TAKE)
    cursor_values: list[Any] | None = None
    if paginate.cursor is not None:
        try:
            decoded = decode_cursor(paginate.cursor)
        except ValueError as err:
            raise RtDbError(ErrorCode.BAD_REQUEST, f"invalid cursor: {err}") from err
        if len(decoded) != len(sort_cols):
            raise RtDbError(
                ErrorCode.BAD_REQUEST,
                f"cursor has {len(decoded)} value(s) but this query sorts over "
                f"{len(sort_cols)} column(s)",
            )
        _validate_cursor_values(decoded, sort_cols, table_def)
        cursor_values = decoded

    if cursor_values is not None:
        rows = [
            row
            for row in sorted_rows
            if _is_after_cursor(row, cursor_values, sort_cols, col_types, direction, ranks)
        ]
    else:
        rows = sorted_rows

    has_next = len(rows) > num_items
    page = rows[:num_items]
    docs = [make_doc(row) for row in page]

    out: dict[str, Any] = {"docs": docs}
    if has_next and page:
        last = page[-1]
        keyset = [_sort_value(last, col, ranks) for col in sort_cols]
        out["nextCursor"] = encode_cursor(keyset)
    return out


def _validate_cursor_values(
    cursor_values: list[Any],
    sort_cols: list[tuple[str, str | None]],
    table_def: TableDef,
) -> None:
    for (kind, fld), value in zip(sort_cols, cursor_values, strict=True):
        if kind == "index":
            if fld is not None and value is not None:
                # Cursor components stay in the server's minted (stored) wire
                # form: an int64 field's cursor value is a decimal STRING —
                # the server's cursor decode rejects JSON numbers there even
                # though its eq/filter paths now accept them (RT-002 loosened
                # eq, not cursors).
                field_ty = table_def.fields.get(fld)
                inner = field_ty
                if inner is not None and _field_type_tag(inner) == "optional":
                    inner = (
                        inner.get("inner")
                        if isinstance(inner, dict)
                        else getattr(inner, "inner", None)
                    )
                from .store import is_int64_string

                if inner is not None and _field_type_tag(inner) == "int64":
                    if not is_int64_string(value):
                        raise RtDbError(
                            ErrorCode.BAD_REQUEST, "cursor value must be an int64 string"
                        )
                else:
                    _coerce_index_value(table_def, fld, value)
        elif kind == "createdAt" and not _is_number(value):
            raise RtDbError(
                ErrorCode.BAD_REQUEST,
                "cursor value for created_at must be a number",
            )
        elif kind == "rank" and not _is_number(value):
            # ENH-030: a ranked terminal's cursor carries its score first; a
            # non-numeric value there would otherwise reach the comparator.
            raise RtDbError(ErrorCode.BAD_REQUEST, "cursor value for rank must be a number")
        elif kind == "id" and not isinstance(value, str):
            raise RtDbError(ErrorCode.BAD_REQUEST, "cursor value for id must be a string")


def _is_after_cursor(
    row: StoredRow,
    cursor_values: list[Any],
    sort_cols: list[tuple[str, str | None]],
    col_types: list[_PgType],
    direction: str,
    ranks: Mapping[str, float] | None = None,
) -> bool:
    for i in range(len(sort_cols)):
        prefix_equal = True
        for j in range(i):
            rv = _sort_value(row, sort_cols[j], ranks)
            if _compare_index_values(rv, cursor_values[j], col_types[j]) != 0:
                prefix_equal = False
                break
        if not prefix_equal:
            continue
        rv = _sort_value(row, sort_cols[i], ranks)
        c = _compare_index_values(rv, cursor_values[i], col_types[i])
        ahead = c > 0 if direction == "asc" else c < 0
        if ahead:
            return True
    return False


def _sort_value(
    row: StoredRow, col: tuple[str, str | None], ranks: Mapping[str, float] | None = None
) -> Any:
    kind, fld = col
    if kind == "createdAt":
        return row.created_at
    if kind == "id":
        return row.id
    if kind == "rank":
        # ENH-030: a ranked terminal's score is computed per query, not stored
        # on the row, so it arrives in `ranks` keyed by the row's unique id.
        return ranks[row.id] if ranks is not None else None
    return row.doc.get(fld) if fld is not None else None


#: Word cap on the harness ``_searchSnippet`` excerpt — the server's
#: ``ts_headline`` ``MaxWords=35`` bound (``SNIPPET_HEADLINE_OPTS`` in
#: ``server/src/query.rs``). ``MinWords=15`` has no harness analogue: the
#: excerpt simply runs to the cap (or the end of the text).
_WEBSEARCH_SNIPPET_MAX_WORDS = 35


@dataclass
class _Websearch:
    """Parsed websearch query — the output of :func:`_parse_websearch`.

    ``segments`` are AND-groups joined by OR (websearch precedence: ``&``
    binds tighter than ``|`` — ``a b or c`` is ``(a & b) | c``); each unit is
    a word tuple — one word for a bare term, the phrase words for a quoted
    span (matched as a contiguous run). ``excluded`` units (from ``-term``)
    filter globally: a doc containing one never matches.
    """

    segments: list[list[tuple[str, ...]]]
    excluded: list[tuple[str, ...]]


def _websearch_tokens(text: str) -> list[tuple[bool, str]]:
    """Split websearch text into ``(is_phrase, raw)`` tokens: quoted spans and
    whitespace-delimited bare words. An unterminated quote takes the rest of
    the text as one phrase (Postgres behavior)."""
    tokens: list[tuple[bool, str]] = []
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if ch.isspace():
            i += 1
        elif ch == '"':
            end = text.find('"', i + 1)
            if end == -1:
                tokens.append((True, text[i + 1 :]))
                break
            tokens.append((True, text[i + 1 : end]))
            i = end + 1
        else:
            j = i
            while j < n and not text[j].isspace() and text[j] != '"':
                j += 1
            tokens.append((False, text[i:j]))
            i = j
    return tokens


def _parse_websearch(text: str) -> _Websearch:
    """Approximate Postgres ``websearch_to_tsquery`` (FM-31).

    Builds the same expression shape PG builds — OR-of-AND-segments over
    positive units — where a unit is a bare word or a quoted phrase (matched
    as a contiguous word run, case-insensitive). ``or`` (outside quotes,
    case-insensitive) starts a new AND-segment; a doubled or leading ``or``
    is a literal word (a PG quirk kept for parity: ``a or or b`` is
    ``a | (or & b)``). ``-word`` — and ``-"a phrase"`` — excludes. Deliberate
    simplifications vs. the live server: stemming is not modeled (exact word
    equality — ``"running"`` misses a doc saying ``runs``), punctuation inside
    tokens is kept verbatim, and an exclusion always filters the whole
    result even where PG would scope it into one ``or`` branch (``x or -y``).
    """
    tokens = _websearch_tokens(text)
    segments: list[list[tuple[str, ...]]] = [[]]
    excluded: list[tuple[str, ...]] = []
    i = 0
    while i < len(tokens):
        is_phrase, raw = tokens[i]
        i += 1
        if is_phrase:
            unit = tuple(w.lower() for w in raw.split())
            if unit:
                segments[-1].append(unit)
            continue
        if raw.lower() == "or" and segments[-1]:
            segments.append([])
            continue
        if raw.startswith("-"):
            body = raw.lstrip("-")
            if body:
                excluded.append((body.lower(),))
                continue
            # A bare `-` negates the next token when it is a quoted phrase
            # (`-"a b"` -> exclude the adjacent run); otherwise it carries no
            # operand and is dropped.
            if i < len(tokens) and tokens[i][0]:
                phrase = tuple(w.lower() for w in tokens[i][1].split())
                i += 1
                if phrase:
                    excluded.append(phrase)
            continue
        segments[-1].append((raw.lower(),))
    return _Websearch(segments=[s for s in segments if s], excluded=excluded)


def _search_field_words(search_def: IndexDef, doc: dict[str, Any]) -> list[str]:
    """The search surface's text as a word list: the index's declared string
    fields joined in order — the same concatenation the server's generated
    tsvector column is built over (``coalesce(f, '') || ' ' || ...``), so
    phrases may span field boundaries here too. Non-string values contribute
    nothing (their tsvector text is empty)."""
    parts = [v for field in search_def.fields if isinstance(v := doc.get(field), str)]
    return " ".join(parts).split()


def _websearch_unit_in(unit: tuple[str, ...], low_words: list[str]) -> bool:
    """A unit matches when its words appear as a contiguous run in the
    lowercased word list — a phrase needs adjacency; a lone word is a 1-run
    (present anywhere)."""
    n = len(unit)
    if n == 0:
        return False
    return any(low_words[i : i + n] == list(unit) for i in range(len(low_words) - n + 1))


def _websearch_matches(parsed: _Websearch, words: list[str]) -> bool:
    """Evaluate a parsed websearch query against one doc's (original-case)
    word list: no excluded unit may match, and some AND-segment must match in
    full. No positive segments (a pure ``-term`` query, or bare punctuation)
    matches everything not excluded — PG's bare ``!term`` behavior."""
    low = [w.lower() for w in words]
    if any(_websearch_unit_in(unit, low) for unit in parsed.excluded):
        return False
    return (not parsed.segments) or any(
        all(_websearch_unit_in(unit, low) for unit in segment) for segment in parsed.segments
    )


def _positive_lexemes(parsed: _Websearch) -> set[str]:
    """Every positive lexeme of a parsed websearch query: each bare term plus
    each phrase's words, flattened across the OR-segments. This is the query
    tree the server's ``ts_headline`` marks AND the set :func:`_tsquery_rank`
    counts against, so the snippet highlight and the ranked score are derived
    from one definition and cannot drift apart."""
    return {w for segment in parsed.segments for unit in segment for w in unit}


def _tsquery_rank(parsed: _Websearch, words: list[str]) -> float:
    """The ``tsquery``-mode relevance stand-in (ENH-030): how many of the doc's
    search-text words are positive query lexemes. Pinned across the client
    harnesses (identical to ``ts-client``'s ``executeSearchTerminal`` score and
    the swift engine's) because ``paginate`` needs a deterministic total order
    to split pages on, and exact ``ts_rank`` is not modeled anywhere in-memory.

    It orders the same way ``ts_rank`` does on the cases that matter: both are
    monotonic in query-lexeme frequency. Used ONLY by the paginated path — the
    unpaginated ``search`` arm still returns matches in insertion order (see
    :meth:`_QueryEngine._execute_tsquery_search`)."""
    positives = _positive_lexemes(parsed)
    return float(sum(1 for w in words if w.lower() in positives))


def _trgm_score(search_def: IndexDef, doc: dict[str, Any], needle: str) -> float | None:
    """The ``trgm``-mode similarity stand-in for one doc, pinned across the
    client harnesses: over the search index's declared string fields whose
    lowercased value contains the lowercased query, ``len(query) /
    len(field)`` (a shorter containing field is a closer match), maxed across
    fields — mirroring the server's ``GREATEST(similarity(...))``. ``None``
    when no field contains the query, i.e. the doc does not match."""
    best: float | None = None
    for field in search_def.fields:
        value = doc.get(field)
        if not isinstance(value, str):
            continue
        text = value.lower()
        if needle in text:
            # An empty field cannot contain a non-empty query; keep the
            # empty-field case to a finite 0.0 score (rust harness parity).
            score = len(needle) / len(text) if text else 0.0
            if best is None or score > best:
                best = score
    return best


def _websearch_snippet(parsed: _Websearch, words: list[str]) -> str:
    """The ``_searchSnippet`` stand-in: a ≤35-word excerpt (the server's
    ``ts_headline`` ``MaxWords`` bound) starting at the first matched word,
    with every positive-unit word wrapped in ``<mark>...</mark>`` — phrases
    render as adjacent per-word marks, like the server. Excluded words are
    not marked (the headline renders the positive tree only). Each stored
    word is HTML-escaped like the server's headline source, so only these
    ``<mark>`` tags are raw markup."""
    mark = _positive_lexemes(parsed)
    start = next((i for i, w in enumerate(words) if w.lower() in mark), 0)
    window = words[start : start + _WEBSEARCH_SNIPPET_MAX_WORDS]
    return " ".join(_snippet_word(w, w.lower() in mark) for w in window)


def _snippet_word(word: str, matched: bool) -> str:
    """One word of the ``_searchSnippet`` excerpt: HTML-escaped like the server's
    headline source (``&``, ``<`` and ``>`` as entities), wrapped in ``<mark>``
    when it is a match."""
    escaped = html.escape(word, quote=False)
    return f"<mark>{escaped}</mark>" if matched else escaped


class _QueryEngine(_Core):
    """The ``run_query`` dispatcher and one executor per query terminal."""

    def run_query(self, q: Query) -> Any:
        """Execute a one-shot query. Returns the terminal result:

        * ``get(id)`` / ``first`` → merged doc, or ``None`` when absent.
        * ``unique`` → merged doc, ``None`` when zero match, or
          :class:`RtDbError` ``PRECONDITION_FAILED`` when more than one matches.
        * ``count`` → ``int``.
        * ``take`` / ``collect`` → ``list`` of merged docs.
        * ``paginate`` → ``{"docs": [...], "nextCursor"?: str}``.
        * ``search`` → list of merged docs narrowed by the terminal's optional
          ``filter`` (ranking is not modeled — every table row is a candidate).
        * ``vectorSearch`` → list of merged docs narrowed by the terminal's
          optional ``filter`` (vector similarity is not modeled — every table
          row is a candidate; ``hybridSearch`` still returns an empty list).
        * any ranked terminal ``+ paginate`` (ENH-030) → the same
          ``{"docs": [...], "nextCursor"?: str}`` envelope the btree
          ``paginate`` terminal returns. ``paginate`` composes with
          ``search``/``vectorSearch``/``hybridSearch`` as a peer clause the way
          ``take`` already composes with ``search``: it changes the row cap and
          the result shape, never which terminal runs.

        ``filter`` is structurally validated once up front, then evaluated per
        row. A ``fields`` projection is validated once up front (before every
        terminal, including ``get``) and applied to each doc-bearing
        terminal's result; the doc-less terminals (``count``/``distinct``/
        ``aggregate``) are unaffected. See the module docs for the
        unimplemented terminals.
        """
        table_def = self._require_table(q.table)
        # Lookup validation runs before projection validation (mirrors ts
        # executeQuery): it resolves the alias list the projection gate admits.
        lookup_aliases = _validate_lookups(q, self._require_table)
        # Projection validation runs before every terminal dispatch so all
        # shapes (including `get`) reject unknown field names — the same gate
        # the server's compile_query applies before its early returns.
        if q.fields is not None:
            _validate_projection(table_def, q.fields, lookup_aliases)
        fields = q.fields
        eq = q.eq or []
        has_range = q.gt is not None or q.gte is not None or q.lt is not None or q.lte is not None

        def _expand(result: Any) -> Any:
            """Lookup expansion at the dispatcher seam — before the projection,
            so joined keys participate in it (mirrors server ``execute_query``,
            which expands immediately before ``project_result``)."""
            if not q.lookups:
                return result
            return _expand_lookups(result, q, self._require_table, self._lookup_rows)

        if q.get is not None:
            return _project_doc(_expand(self._execute_get_terminal(q, eq, has_range)), fields)

        _check_query_combinations(q)

        if q.vector_search is not None:
            return _project_ranked_result(
                _expand(self._execute_vector_search_terminal(q, table_def, eq, has_range)), fields
            )
        if q.search is not None:
            return _project_ranked_result(
                _expand(self._execute_search_terminal(q, table_def, eq, has_range)), fields
            )
        if q.hybrid_search is not None:
            return _project_ranked_result(
                _expand(self._execute_hybrid_search_terminal(q, table_def, eq, has_range)), fields
            )

        plan = _prepare_scan(q, table_def, eq, has_range)
        filtered = self._fetch_filtered_rows(q, plan, table_def.fields)

        if q.count:
            return self._execute_count_terminal(filtered)

        if q.distinct:
            return self._execute_distinct_terminal(
                table_def, plan.index_def, plan.typed_eq, filtered
            )

        if q.aggregate is not None:
            return self._execute_aggregate_terminal(
                q, table_def, plan.index_def, plan.typed_eq, filtered
            )

        direction = q.order or "asc"
        _sort_filtered_rows(filtered, table_def, plan.index_def, plan.typed_eq, direction)

        if q.paginate is not None:
            page: Any = self._execute_paginate_terminal(
                q.paginate, table_def, filtered, plan.index_def, plan.typed_eq, direction
            )
            page = _expand(page)
            if fields is not None:
                page["docs"] = _project_docs(page["docs"], fields)
            return page

        result: Any = self._execute_collect_terminal(q, filtered)
        result = _expand(result)
        if fields is not None:
            result = (
                _project_docs(result, fields)
                if isinstance(result, list)
                else _project_doc(result, fields)
            )
        return result

    def _execute_get_terminal(self, q: Query, eq: list[Any], has_range: bool) -> Any:
        """``get(id)`` terminal: point read by id, exclusive of every other clause.

        Lift of the former inline ``if q.get is not None:`` arm of
        :meth:`run_query`; mirrors ``ts-client``'s ``executeGetTerminal``. The
        ``unique``/``first``/``count`` locals of ``run_query`` are read here
        straight off ``q`` (``bool | None`` — identical truthiness to the
        ``bool(q.*)`` precomputed locals).
        """
        if (
            q.index is not None
            or eq
            or has_range
            or q.order is not None
            or q.take is not None
            or q.unique
            or q.first
            or q.count
            or q.distinct
            or q.aggregate is not None
            or q.paginate is not None
            or q.filter is not None
            or q.search is not None
            or q.vector_search is not None
            or q.hybrid_search is not None
        ):
            raise RtDbError(
                ErrorCode.BAD_REQUEST,
                "get cannot be combined with index, eq, range bounds, order, take, "
                "unique, first, count, distinct, aggregate, paginate, filter, search, "
                "vector search, or hybrid search",
            )
        assert q.get is not None  # caller dispatches only when get is set
        return self.get(q.table, q.get)

    def _lookup_rows(self, table: str) -> dict[str, dict[str, Any]]:
        """Live (non-stamped) rows of ``table`` merged with system fields —
        the batched child fetch a lookup expansion fans out from (FM-33:
        stamped rows are invisible). The in-memory harness models no
        principal, so joined rows carry no per-row authorization predicates
        (the server appends them to its batched SELECT)."""
        return {
            row.id: _merge_doc(row)
            for (_t, _), row in self._docs.items()
            if _t == table and _is_live(row)
        }

    def _execute_vector_search_terminal(
        self, q: Query, table_def: TableDef, eq: list[Any], has_range: bool
    ) -> Any:
        """``vectorSearch`` terminal.

        Lift of the former inline ``if q.vector_search is not None:`` arm of
        :meth:`run_query`; mirrors ``ts-client``'s ``executeVectorSearchTerminal``.
        Vector similarity is not modeled in-memory, so every table row is a
        candidate (the sound over-approximation); a declared ``filter`` narrows
        the set via :func:`_eval_filter_expr`. Without ``paginate`` the
        terminal's ``limit`` is not applied — without ranking there is no
        meaningful "top N". With ``paginate`` (ENH-030) ``limit`` regains its
        server meaning as the candidate-pool size; see
        :meth:`_execute_vector_search_paginated`.
        """
        assert q.vector_search is not None  # caller dispatches only when set
        if (
            q.index is not None
            or eq
            or has_range
            or q.order is not None
            or q.unique
            or q.first
            or q.count
            or q.filter is not None
            or q.search is not None
            or q.take is not None
            or q.hybrid_search is not None
        ):
            raise RtDbError(
                ErrorCode.BAD_REQUEST,
                "vectorSearch cannot be combined with any other terminal",
            )
        vector_index = _require_vector_index(table_def, q.vector_search.index)
        _require_dimensions("vectorSearch", q.vector_search.vector, vector_index, "index")
        if not 1 <= q.vector_search.limit <= _VECTOR_SEARCH_MAX_LIMIT:
            raise RtDbError(
                ErrorCode.BAD_REQUEST,
                f"vectorSearch limit must be 1..={_VECTOR_SEARCH_MAX_LIMIT}",
            )
        if q.vector_search.filter is not None:
            _validate_filter(q.vector_search.filter, table_def)
        vector_candidates: list[StoredRow] = [
            row for (t, _id), row in self._docs.items() if t == q.table and _is_live(row)
        ]
        if q.vector_search.filter is not None:
            vector_candidates = [
                row
                for row in vector_candidates
                if _eval_filter_expr(q.vector_search.filter, row.doc, table_def.fields)
            ]
        if q.paginate is not None:
            return self._execute_vector_search_paginated(
                q.paginate, table_def, vector_candidates, q.vector_search.limit
            )
        return [_merge_doc(row) for row in vector_candidates]

    def _execute_vector_search_paginated(
        self,
        paginate: Any,
        table_def: TableDef,
        candidates: list[StoredRow],
        limit: int,
    ) -> dict[str, Any]:
        """``vectorSearch`` + ``paginate`` (ENH-030): keyset paging over the
        filter-narrowed candidate set.

        DISTANCE ORDERING IS NOT MODELLED. The unpaginated terminal returns
        filter-narrowed candidates rather than metric-ranked neighbors, and
        that stays true here — so the paged order is the deterministic
        tie-breaker order the server applies *after* its distance key
        (``created_at`` desc, then ``id`` desc), never a distance ranking. What
        this path pins is the page SPLIT (non-overlapping, resumable, totally
        ordered), not which neighbors rank first.

        The terminal's ``limit`` keeps its server meaning — the size of the
        ranked candidate POOL — and ``num_items`` slices that pool into pages.
        The pool is cut AFTER the sort, so its membership is a property of the
        order rather than of dict insertion order; that is what makes the pages
        concatenate to exactly the pool.
        """
        pool = sorted(candidates, key=cmp_to_key(_created_at_id_desc))[:limit]
        sort_cols: list[tuple[str, str | None]] = [("createdAt", None), ("id", None)]
        col_types: list[_PgType] = [_NUMBER, _TEXT]
        return _paginate_result(paginate, table_def, pool, sort_cols, col_types, "desc")

    def _execute_search_terminal(
        self, q: Query, table_def: TableDef, eq: list[Any], has_range: bool
    ) -> Any:
        """``search`` terminal.

        Lift of the former inline ``if q.search is not None:`` arm of
        :meth:`run_query`; mirrors ``ts-client``'s ``executeSearchTerminal``.
        A declared ``filter`` narrows the candidate set via
        :func:`_eval_filter_expr`. ``tsquery`` mode (the default) approximates
        the server's ``websearch_to_tsquery`` match — quoted phrases require
        adjacency, ``or`` unions, ``-term`` excludes, other terms ANDed
        (:func:`_parse_websearch`; stemming and ``ts_rank`` are not modeled) —
        and routes to :meth:`_execute_tsquery_search`. ``trgm`` mode (FM-30)
        matches for real — substring containment is modeled — and routes to
        :meth:`_execute_trgm_search`.

        ENH-030: ``paginate`` composes here as a peer clause, the same way
        ``take`` does, and routes both modes to
        :meth:`_execute_search_paginated` instead. ``take`` + ``paginate``
        remains rejected — by the shared combination table, before dispatch.
        """
        assert q.search is not None  # caller dispatches only when set
        if (
            q.index is not None
            or eq
            or has_range
            or q.order is not None
            or q.unique
            or q.first
            or q.count
            or q.filter is not None
            or q.vector_search is not None
            or q.hybrid_search is not None
        ):
            raise RtDbError(
                ErrorCode.BAD_REQUEST,
                "search cannot be combined with index, eq, range bounds, order, "
                "unique, first, count, filter, vector search, or hybrid search",
            )
        # Shared validation prologue — mirrors the server's ``compile_search``
        # order and applies to BOTH modes: empty query text, then search-index
        # resolution (a btree name is not a search surface), then the
        # snippet+trgm rejection (a snippet needs a tsquery tree to highlight),
        # then filter shape.
        _validate_query_text("search", q.search.query)
        search_def = next(
            (i for i in table_def.indexes if i.name == q.search.index and i.search), None
        )
        if search_def is None:
            raise RtDbError(ErrorCode.BAD_REQUEST, f"search index '{q.search.index}' not found")
        # FM-30: mirrors server `compile_search` — `trgm` mode requires the
        # index to have declared (or been grandfathered) `trgm: true`.
        if q.search.mode == "trgm" and not search_def.trgm:
            raise RtDbError(
                ErrorCode.BAD_REQUEST,
                f"search index '{q.search.index}' does not declare trgm: true"
                " — trgm mode requires it",
            )
        if q.search.snippet is True and q.search.mode == "trgm":
            raise RtDbError(ErrorCode.BAD_REQUEST, "snippet is only supported in tsquery mode")
        if q.search.rank_mode is not None and q.search.mode == "trgm":
            raise RtDbError(ErrorCode.BAD_REQUEST, "rankMode is only supported in tsquery mode")
        if q.search.min_similarity is not None:
            if q.search.mode != "trgm":
                raise RtDbError(
                    ErrorCode.BAD_REQUEST, "minSimilarity is only supported in trgm mode"
                )
            if not 0.0 <= q.search.min_similarity <= 1.0:
                raise RtDbError(ErrorCode.BAD_REQUEST, "minSimilarity must be between 0 and 1")
        if q.search.filter is not None:
            _validate_filter(q.search.filter, table_def)
        candidates: list[StoredRow] = [
            row for (t, _id), row in self._docs.items() if t == q.table and _is_live(row)
        ]
        if q.search.filter is not None:
            candidates = [
                row
                for row in candidates
                if _eval_filter_expr(q.search.filter, row.doc, table_def.fields)
            ]
        if q.paginate is not None:
            return self._execute_search_paginated(q, table_def, search_def, candidates)
        if q.search.mode == "trgm":
            return self._execute_trgm_search(q, search_def, candidates)
        return self._execute_tsquery_search(q, search_def, candidates)

    def _execute_search_paginated(
        self,
        q: Query,
        table_def: TableDef,
        search_def: IndexDef,
        candidates: list[StoredRow],
    ) -> dict[str, Any]:
        """``search`` + ``paginate`` (ENH-030): keyset paging over the RANKED
        match set, in both search modes.

        The server pages the terminal's own ``ORDER BY`` — ``<rank> DESC,
        created_at DESC, id DESC`` — so a correct page split needs a
        deterministic TOTAL order over the matches. This engine's unpaginated
        ``tsquery`` arm has none: it returns matches in insertion order and
        documents ``ts_rank`` as unmodeled. The paginated path therefore scores
        each match with the ranking stand-in pinned across the client harnesses
        (:func:`_tsquery_rank` for ``tsquery``, :func:`_trgm_score` for
        ``trgm`` — the same similarity the unpaginated ``trgm`` arm already
        ranks by) and sorts by it before paging. The UNPAGINATED arms are
        untouched.

        The cursor is ``[rank, created_at, id]``, all three descending, minted
        by :func:`_paginate_result` from the page's last row. Cursor bytes are
        this engine's own — minted and consumed here, never compared to the
        server's.
        """
        assert q.search is not None and q.paginate is not None  # dispatched only when both set
        snippet = q.search.snippet is True
        ranks: dict[str, float] = {}
        snippets: dict[str, str] = {}
        matched: list[StoredRow] = []
        if q.search.mode == "trgm":
            needle = q.search.query.lower()
            for row in candidates:
                score = _trgm_score(search_def, row.doc, needle)
                if score is None:
                    continue
                if q.search.min_similarity is not None and score < q.search.min_similarity:
                    continue
                ranks[row.id] = score
                matched.append(row)
        else:
            parsed = _parse_websearch(q.search.query)
            for row in candidates:
                words = _search_field_words(search_def, row.doc)
                if not _websearch_matches(parsed, words):
                    continue
                ranks[row.id] = _tsquery_rank(parsed, words)
                if snippet:
                    snippets[row.id] = _websearch_snippet(parsed, words)
                matched.append(row)

        def cmp(a: StoredRow, b: StoredRow) -> int:
            c = (ranks[a.id] < ranks[b.id]) - (ranks[a.id] > ranks[b.id])
            return c if c != 0 else _created_at_id_desc(a, b)

        matched.sort(key=cmp_to_key(cmp))

        def make_doc(row: StoredRow) -> dict[str, Any]:
            doc = _merge_doc(row)
            if snippet:
                # The lookup is total: the shared prologue rejects
                # `snippet` + `mode="trgm"`, so `snippet` implies the tsquery
                # branch above, which fills `snippets` for every matched row.
                doc["_searchSnippet"] = snippets[row.id]
            return doc

        sort_cols: list[tuple[str, str | None]] = [
            ("rank", None),
            ("createdAt", None),
            ("id", None),
        ]
        col_types: list[_PgType] = [_NUMBER, _NUMBER, _TEXT]
        return _paginate_result(
            q.paginate,
            table_def,
            matched,
            sort_cols,
            col_types,
            "desc",
            ranks=ranks,
            make_doc=make_doc,
        )

    def _execute_tsquery_search(
        self, q: Query, search_def: IndexDef, candidates: list[StoredRow]
    ) -> list[dict[str, Any]]:
        """``search`` terminal, default ``tsquery`` mode (FM-31): websearch match.

        Approximates the server's ``tsvector @@ websearch_to_tsquery`` over the
        index's fields: exact case-insensitive word equality (stemming is not
        modeled — ``"running"`` does not match ``runs``), phrases as contiguous
        word runs, ``or`` as a union of AND-segments, ``-term`` as exclusion.
        Ranking (``ts_rank``) is not modeled, so hits return in insertion
        order and ``take`` is not applied (the matched set is a sound
        superset of any server top-N). ``snippet=True`` attaches a
        ``_searchSnippet`` to each hit — a ≤35-word excerpt with matched words
        wrapped in ``<mark>`` (the ``ts_headline`` stand-in; the server's
        MaxWords=35/MinWords=15 bounds are approximated by the word cap). The
        caller's shared prologue already rejected an empty query, resolved the
        search index, and rejected ``snippet`` + ``trgm``.
        """
        assert q.search is not None  # caller dispatches only in the tsquery arm
        parsed = _parse_websearch(q.search.query)
        snippet = q.search.snippet is True
        out: list[dict[str, Any]] = []
        for row in candidates:
            words = _search_field_words(search_def, row.doc)
            if not _websearch_matches(parsed, words):
                continue
            doc = _merge_doc(row)
            if snippet:
                doc["_searchSnippet"] = _websearch_snippet(parsed, words)
            out.append(doc)
        return out

    def _execute_trgm_search(
        self, q: Query, search_def: IndexDef, candidates: list[StoredRow]
    ) -> list[dict[str, Any]]:
        """``search`` terminal, ``mode="trgm"`` (FM-30): substring matching.

        Case-insensitive substring containment over the search index's declared
        fields — the stand-in for the server's ``ILIKE '%query%'``. Ranking is
        the deterministic similarity pinned across the client harnesses: a doc
        scores ``len(query) / len(field)`` on each field whose lowercased value
        contains the lowercased query (a shorter containing field is a closer
        match) and ranks by its best field, mirroring the server's
        ``GREATEST(similarity(...))`` shape. Ties break ``created_at`` desc
        then ``id`` desc. ``take`` (capped to ``MAX_TAKE``) limits the result.
        Non-string field values never contain the query. The caller's shared
        prologue already rejected an empty query and resolved the search
        index (``search_def``).
        """
        assert q.search is not None  # caller dispatches only in the trgm arm
        needle = q.search.query.lower()
        scored: list[tuple[float, StoredRow]] = []
        for row in candidates:
            best = _trgm_score(search_def, row.doc, needle)
            if best is not None and (
                q.search.min_similarity is None or best >= q.search.min_similarity
            ):
                scored.append((best, row))

        def cmp(a: tuple[float, StoredRow], b: tuple[float, StoredRow]) -> int:
            (sa, ra), (sb, rb) = a, b
            c = (sa < sb) - (sa > sb)
            return c if c != 0 else _created_at_id_desc(ra, rb)

        scored.sort(key=cmp_to_key(cmp))
        limit = q.take if q.take is not None else MAX_TAKE
        return [_merge_doc(row) for _score, row in scored[:limit]]

    def _execute_hybrid_search_terminal(
        self, q: Query, table_def: TableDef, eq: list[Any], has_range: bool
    ) -> Any:
        """``hybridSearch`` terminal.

        Lift of the former inline ``if q.hybrid_search is not None:`` arm of
        :meth:`run_query`; mirrors ``ts-client``'s ``executeHybridSearchTerminal``.
        Standalone apart from ``paginate`` (ENH-030): it rejects every other
        peer. RRF ranking is not modeled in-memory, so a valid hybridSearch
        returns an empty list (the sound stub — the combination guards the
        server enforces are still exercised).
        """
        assert q.hybrid_search is not None  # caller dispatches only when set
        if (
            q.index is not None
            or eq
            or has_range
            or q.order is not None
            or q.unique
            or q.first
            or q.count
            or q.distinct
            or q.aggregate is not None
            or q.filter is not None
            or q.search is not None
            or q.vector_search is not None
            or q.take is not None
        ):
            raise RtDbError(
                ErrorCode.BAD_REQUEST,
                "hybridSearch cannot be combined with any other terminal",
            )
        _validate_query_text("hybridSearch", q.hybrid_search.query)
        _check_hybrid_vector(table_def, q.hybrid_search)
        if q.paginate is not None:
            # ENH-030: RRF ranking is not modeled, so the unpaginated stub has
            # no rows — a paginated hybridSearch is therefore an empty PAGE
            # with NO `nextCursor` (there is no last row to mint one from). A
            # supplied cursor is inert and deliberately neither decoded nor
            # validated: the stub has nothing to resume past, and rejecting a
            # cursor the server answers with a page would be the worse lie.
            return {"docs": []}
        return []

    def _execute_count_terminal(self, filtered: list[StoredRow]) -> int:
        """``count`` terminal: number of matching rows.

        Lift of the former inline ``if count:`` arm of :meth:`run_query`; mirrors
        ``ts-client``'s ``executeCountTerminal``.
        """
        return len(filtered)

    def _execute_distinct_terminal(
        self,
        table_def: TableDef,
        index_def: IndexDef | None,
        typed_eq: list[Any],
        filtered: list[StoredRow],
    ) -> list[Any]:
        """``distinct`` terminal: unique values of the index field immediately
        after the eq prefix over the matching set, sorted ascending, capped by
        ``MAX_TAKE``. Absent field values appear as one ``None`` entry sorted
        last — the server's ``SELECT DISTINCT to_jsonb("<col>")`` keeps a
        single NULL row and ``ORDER BY v`` defaults to NULLS LAST. An int64
        field projects through the decimal-string wire convention (RT-014):
        values emit as decimal strings, ordered and capped as numbers.

        Lift of the former inline ``if q.distinct:`` arm of :meth:`run_query`;
        mirrors ``ts-client``'s ``executeDistinctTerminal``.
        """
        if index_def is None or len(typed_eq) >= len(index_def.fields):
            raise RtDbError(
                ErrorCode.BAD_REQUEST,
                "distinct requires an index field beyond the eq prefix",
            )
        field = index_def.fields[len(typed_eq)]
        field_pg = _pg_for_field(table_def, field)
        seen: set[str] = set()
        distinct_values: list[Any] = []
        for row in filtered:
            v = row.doc.get(field)
            # RT-014: an int64 field projects through the same decimal-string
            # wire convention as aggregate sum/min/max (``to_jsonb(col)::text``)
            # — every distinct value emits as its exact decimal string (a raw
            # JSON number loses precision past 2^53), and equal values stored
            # in mixed str/int forms collapse onto one row like the server's
            # DISTINCT.
            if field_pg == _INT64 and v is not None and not isinstance(v, str):
                v = str(v)
            key = _dedupe_key(_number_key(field_pg, v))
            if key not in seen:
                seen.add(key)
                distinct_values.append(v)
        distinct_values.sort(key=cmp_to_key(lambda a, b: _compare_index_values(a, b, field_pg)))
        return distinct_values[:MAX_TAKE]

    def _execute_aggregate_terminal(
        self,
        q: Query,
        table_def: TableDef,
        index_def: IndexDef | None,
        typed_eq: list[Any],
        filtered: list[StoredRow],
    ) -> Any:
        """``aggregate`` terminal: ``<OP>`` over the index field after the eq
        prefix (``groupBy``: group by that field, aggregate the next).

        ``count`` aggregates rows, not a field — it consumes no aggregate index
        field (a scalar ``count`` needs no index at all; a grouped ``count``
        needs one index field beyond the eq prefix to group by). Null agg
        values are skipped for the field-bearing ops (SQL ``NULL`` semantics);
        an empty scalar set -> ``None`` (``count`` -> ``0``); rows missing the
        group field form one ``null`` group, sorted last (the server's
        ``GROUP BY`` includes the SQL ``NULL`` group under ``NULLS LAST``);
        groups are ordered by key asc and capped by ``MAX_TAKE``.

        Lift of the former inline ``if q.aggregate is not None:`` arm of
        :meth:`run_query`; mirrors ``ts-client``'s ``executeAggregateTerminal``.
        """
        agg = q.aggregate
        assert agg is not None  # caller dispatches only when set
        eq_len = len(typed_eq)

        # Server parity: exactly one of ``op`` (legacy scalar) or ``aggregates``
        # (wire v2 alias map) must be set - both or neither is BadRequest.
        if agg.op is None and agg.aggregates is None:
            raise RtDbError(ErrorCode.BAD_REQUEST, "aggregate requires op or aggregates")
        if agg.op is not None and agg.aggregates is not None:
            raise RtDbError(
                ErrorCode.BAD_REQUEST, "aggregate op and aggregates are mutually exclusive"
            )

        # V2 explicit group fields and/or multiple aliased operations. These
        # shapes are additive; the legacy bool groupBy path below remains
        # unchanged for byte/result compatibility.
        explicit_groups = isinstance(agg.group_by, list)
        multi_ops = agg.aggregates is not None
        if explicit_groups or multi_ops:
            if agg.aggregates is not None:
                operations: dict[str, Any] = dict(agg.aggregates)
            else:
                legacy_op = agg.op
                assert legacy_op is not None  # guarded above: aggregates unset means op set
                operations = {legacy_op: legacy_op}
            needs_field = any(op != AggregateOp.COUNT for op in operations.values())
            # An ungrouped map of counts counts rows, so it needs no index.
            if index_def is None and (needs_field or explicit_groups or agg.group_by):
                raise RtDbError(ErrorCode.BAD_REQUEST, "aggregate requires an index")
            index_fields = index_def.fields if index_def is not None else []
            # `aggregates` composed with the legacy `groupBy: true` groups by
            # the same single field the scalar path does (server
            # `compile_aggregate_terminal`'s `GroupBy::Bool(true)` arm) — an
            # explicit field list is the only other grouping form here.
            if isinstance(agg.group_by, list):
                group_fields = list(agg.group_by)
            elif agg.group_by:
                if eq_len >= len(index_fields):
                    raise RtDbError(
                        ErrorCode.BAD_REQUEST,
                        "aggregate groupBy requires an index field beyond the eq prefix",
                    )
                group_fields = [index_fields[eq_len]]
            else:
                group_fields = []
            positions = index_fields[eq_len:]
            if explicit_groups and (
                len(set(group_fields)) != len(group_fields)
                or any(f not in positions for f in group_fields)
            ):
                raise RtDbError(
                    ErrorCode.BAD_REQUEST,
                    "aggregate groupBy contains an unknown or duplicate field",
                )
            agg_field = (
                next((f for f in positions if f not in group_fields), None) if needs_field else None
            )
            if needs_field and agg_field is None:
                raise RtDbError(
                    ErrorCode.BAD_REQUEST,
                    "aggregate requires an index field beyond the groupBy fields",
                )
            agg_pg = _pg_for_field(table_def, agg_field) if agg_field is not None else _TEXT
            for op in operations.values():
                if op in (AggregateOp.SUM, AggregateOp.AVG) and agg_pg not in (_NUMBER, _INT64):
                    raise RtDbError(
                        ErrorCode.BAD_REQUEST,
                        f"aggregate op {op} requires a numeric index field",
                    )

            def values(rows: list[StoredRow], op: str) -> Any:
                if op == AggregateOp.COUNT:
                    return len(rows)
                assert agg_field is not None  # validated above for field-bearing ops
                vals = [r.doc.get(agg_field) for r in rows if r.doc.get(agg_field) is not None]
                return _apply_aggregate(op, vals, agg_pg) if vals else None

            if group_fields:
                group_pgs = [_pg_for_field(table_def, f) for f in group_fields]
                grouped: dict[str, tuple[list[Any], list[StoredRow]]] = {}
                for row in filtered:
                    keys = [
                        _int64_group_key(p, row.doc.get(f))
                        for f, p in zip(group_fields, group_pgs, strict=True)
                    ]
                    key = _dedupe_key(
                        [_number_key(p, k) for p, k in zip(group_pgs, keys, strict=True)]
                    )
                    if key not in grouped:
                        grouped[key] = (keys, [])
                    grouped[key][1].append(row)
                out = [
                    {
                        "keys": keys,
                        "values": {alias: values(rows, op) for alias, op in operations.items()},
                    }
                    for keys, rows in grouped.values()
                ]

                def _compare_keys(a: dict[str, Any], b: dict[str, Any]) -> int:
                    for av, bv, pg in zip(a["keys"], b["keys"], group_pgs, strict=True):
                        c = _compare_index_values(av, bv, pg)
                        if c != 0:
                            return c
                    return 0

                out.sort(key=cmp_to_key(_compare_keys))
                return _finish_groups(agg, out, operations, agg_pg, True)
            _finish_groups(agg, [], operations, agg_pg, False)
            return {alias: values(filtered, op) for alias, op in operations.items()}
        # `count` aggregates rows and consumes no aggregate field.
        op = agg.op
        assert op is not None  # exactly-one-of validated above (aggregates unset here)
        needs_field = op != AggregateOp.COUNT

        # Resolve the group field: groupBy always needs one index field
        # beyond the eq prefix.
        if agg.group_by:
            if index_def is None or eq_len >= len(index_def.fields):
                raise RtDbError(
                    ErrorCode.BAD_REQUEST,
                    "aggregate groupBy requires an index field beyond the eq prefix",
                )
            group_field = index_def.fields[eq_len]
        else:
            group_field = None

        # Resolve the aggregate field (count consumes none; the rest need
        # one beyond the eq prefix, or two when grouped).
        if needs_field:
            if index_def is None:
                raise RtDbError(
                    ErrorCode.BAD_REQUEST,
                    "aggregate requires an index field beyond the eq prefix",
                )
            if agg.group_by:
                if eq_len + 1 >= len(index_def.fields):
                    raise RtDbError(
                        ErrorCode.BAD_REQUEST,
                        "aggregate groupBy requires two index fields beyond the eq prefix",
                    )
                agg_field = index_def.fields[eq_len + 1]
            else:
                if eq_len >= len(index_def.fields):
                    raise RtDbError(
                        ErrorCode.BAD_REQUEST,
                        "aggregate requires an index field beyond the eq prefix",
                    )
                agg_field = index_def.fields[eq_len]
            agg_pg = _pg_for_field(table_def, agg_field)
            if op in (AggregateOp.SUM, AggregateOp.AVG) and agg_pg not in (_NUMBER, _INT64):
                raise RtDbError(
                    ErrorCode.BAD_REQUEST,
                    f"aggregate op {op} requires a numeric index field",
                )
        else:
            agg_field = None
            agg_pg = _TEXT  # unused for count

        if group_field is not None:
            group_pg = _pg_for_field(table_def, group_field)
            groups: list[tuple[Any, list[Any]]] = []
            group_index: dict[str, int] = {}
            for row in filtered:
                # Rows missing the group field form one null group (the
                # server's GROUP BY includes the SQL NULL group; the sort
                # below places it last, matching Postgres NULLS LAST).
                k = _int64_group_key(group_pg, row.doc.get(group_field))
                key = _dedupe_key(_number_key(group_pg, k))
                i = group_index.get(key)
                if i is None:
                    i = len(groups)
                    group_index[key] = i
                    groups.append((k, []))
                if agg_field is not None:
                    av = row.doc.get(agg_field)
                    if av is not None:
                        groups[i][1].append(av)
                else:
                    # count: every row in the group counts (COUNT(*)).
                    groups[i][1].append(1)
            if op == AggregateOp.COUNT:
                out: list[dict[str, Any]] = [{"key": k, "value": len(vs)} for k, vs in groups]
            else:
                out = [
                    {"key": k, "value": _apply_aggregate(op, vs, agg_pg) if vs else None}
                    for k, vs in groups
                ]
            out.sort(
                key=cmp_to_key(lambda a, b: _compare_index_values(a["key"], b["key"], group_pg))
            )
            return _finish_groups(agg, out, {op: op}, agg_pg, True)
        _finish_groups(agg, [], {op: op}, agg_pg, False)
        # Scalar path: count returns the matching-row count (0 if none);
        # the field-bearing ops reduce their non-null agg values (None if empty).
        if op == AggregateOp.COUNT:
            return len(filtered)
        assert agg_field is not None  # needs_field is True for every non-count op
        agg_values = [row.doc.get(agg_field) for row in filtered]
        agg_values = [v for v in agg_values if v is not None]
        if not agg_values:
            return None
        return _apply_aggregate(op, agg_values, agg_pg)

    def _execute_collect_terminal(self, q: Query, filtered: list[StoredRow]) -> Any:
        """``unique`` / ``first`` / plain ``collect`` terminal over the sorted
        matching set.

        ``unique`` returns the single match or raises ``PRECONDITION_FAILED``
        when more than one matches (and ``None`` when none match). ``first``
        returns the head match or ``None``. The plain path returns the first
        ``take`` rows (default ``MAX_TAKE``).

        Lift of the former inline trailing tail of :meth:`run_query` (the
        ``if unique: … if first: … return [...]`` block); mirrors
        ``ts-client``'s ``executeCollectTerminal``.
        """
        if q.unique:
            if len(filtered) > 1:
                raise RtDbError(
                    ErrorCode.PRECONDITION_FAILED,
                    "unique query matched multiple documents",
                )
            return _merge_doc(filtered[0]) if filtered else None
        if q.first:
            return _merge_doc(filtered[0]) if filtered else None

        limit = q.take if q.take is not None else MAX_TAKE
        return [_merge_doc(row) for row in filtered[:limit]]

    def _execute_paginate_terminal(
        self,
        paginate: Any,
        table_def: TableDef,
        filtered: list[StoredRow],
        index_def: IndexDef | None,
        typed_eq: list[Any],
        direction: str,
    ) -> Any:
        """``paginate`` terminal: keyset-cursor paging over the sorted set.

        The sort columns mirror the producing sort (unbound index fields
        after the eq prefix, then ``createdAt``, then ``id``); the cursor
        encodes one value per column."""
        unbound_fields: list[str] = (
            index_def.fields[len(typed_eq) :] if index_def is not None else []
        )
        sort_cols: list[tuple[str, str | None]] = [
            *[("index", f) for f in unbound_fields],
            ("createdAt", None),
            ("id", None),
        ]
        col_types: list[_PgType] = [
            _pg_for_field(table_def, fld)
            if kind == "index" and fld is not None
            else (_NUMBER if kind == "createdAt" else _TEXT)
            for kind, fld in sort_cols
        ]
        return _paginate_result(paginate, table_def, filtered, sort_cols, col_types, direction)

    def _fetch_filtered_rows(
        self, q: Query, plan: _ScanPlan, fields: Mapping[str, Any]
    ) -> list[StoredRow]:
        """Row fetch + filter (eq prefix -> range -> filter hook) over
        ``self._docs``. FM-33: soft-deleted rows are absent to every read
        terminal (the server's ``compile_scan_where`` ``deleted_at IS NULL``
        literal). ``fields`` is the table's declared field map — the filter
        evaluator's typed-int64 arm keys off it (ENH-027)."""
        index_def = plan.index_def
        typed_eq = plan.typed_eq
        range_field = plan.range_field
        range_pg = plan.range_pg
        gt, gte, lt, lte = plan.gt, plan.gte, plan.lt, plan.lte
        # Row fetch + filter (eq prefix -> range -> filter hook). FM-33:
        # soft-deleted rows are absent to every read terminal (the server's
        # `compile_scan_where` `deleted_at IS NULL` literal).
        filtered: list[StoredRow] = []
        for (t, _id), row in self._docs.items():
            if t != q.table:
                continue
            if not _is_live(row):
                continue
            if index_def is not None:
                ok = True
                for i, tv in enumerate(typed_eq):
                    rv = row.doc.get(index_def.fields[i])
                    if rv is None or rv != tv:
                        ok = False
                        break
                if not ok:
                    continue
            if range_field is not None:
                v = row.doc.get(range_field)
                if v is None:
                    continue
                if gt is not None and _compare_index_values(v, gt, range_pg) <= 0:
                    continue
                if gte is not None and _compare_index_values(v, gte, range_pg) < 0:
                    continue
                if lt is not None and _compare_index_values(v, lt, range_pg) >= 0:
                    continue
                if lte is not None and _compare_index_values(v, lte, range_pg) > 0:
                    continue
            if q.filter is not None and not _eval_filter_expr(q.filter, row.doc, fields):
                continue
            filtered.append(row)
        return filtered
