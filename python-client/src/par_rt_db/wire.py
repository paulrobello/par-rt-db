"""Wire types — the fourth implementation of par-rt-db's JSON contract.

Mirrors ``server/src/protocol.rs`` and ``server/src/query.rs`` (cross-checked
against ``ts-client/src/protocol.ts`` and ``rust-client/src/wire.rs``) field-for-field.
Discriminator unions:

* ``ScheduleWhen`` is tagged by ``type`` (camelCase variants:
  ``afterMs``/``runAt``/``cron``/``interval``).
* ``FilterExpr`` is tagged by ``op`` (lowercase variants: ``eq``/``neq``/``gt``/``gte``/
  ``lt``/``lte``/``in``/``and``/``or``/``not``/``contains``/``exists``/``olderThan``).

Message and Schema families (``ClientMessage``/``ServerMessage``) are appended in
later tasks; the leaf types below are placed so that append is clean.

``extra='forbid'`` everywhere mirrors Rust's ``deny_unknown_fields``. Message/Schema/
Schedule/AuthedUser fields are camelCase on the wire; Python names are snake_case
via ``alias_generator=to_camel``.
"""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_serializer,
    model_validator,
)
from pydantic_core.core_schema import SerializationInfo, SerializerFunctionWrapHandler


def to_camel(name: str) -> str:
    """snake_case -> camelCase alias (e.g. ``due_at`` -> ``dueAt``)."""
    head, *tail = name.split("_")
    return head + "".join(p.title() for p in tail)


class _Camel(BaseModel):
    """Base for wire models whose JSON keys are camelCase and reject unknown fields."""

    model_config = ConfigDict(
        extra="forbid",
        populate_by_name=True,
        alias_generator=to_camel,
    )


#: The wire protocol version this client speaks (ARC-013). Sent as
#: ``protocolVersion`` on the WS ``auth`` frame and as the ``X-Rtdb-Protocol``
#: HTTP header; a server whose ``PROTOCOL_VERSION`` is older rejects a value
#: greater than its own with ``UNSUPPORTED_PROTOCOL``. Version 3 adds the
#: ``presenceDelta`` server frame, which the server emits only to connections
#: that negotiated at least this version. Mirrors server
#: ``protocol::PROTOCOL_VERSION``.
PROTOCOL_VERSION = 3


class AuthedUser(_Camel):
    """Authenticated principal.

    ``email``/``name`` serialize as JSON ``null`` when absent; ``githubLogin``/
    ``githubId``/``userId``/``sessionId`` are omitted entirely on the wire when
    ``None`` (mirrors the server's ``#[serde(skip_serializing_if = "Option::is_none")]``).

    ``kind`` is narrowed to ``Literal["user", "machine"]`` (ARC-004/QA-008) so a
    typo is rejected at parse time, mirroring the server's ``UserKind`` enum.
    """

    kind: Literal["user", "machine"]
    email: str | None = None
    name: str | None = None
    github_login: str | None = None
    github_id: int | None = None
    user_id: str | None = None
    session_id: str | None = None

    @model_serializer(mode="wrap")
    def _drop_none_github(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        for alias in ("githubLogin", "githubId", "userId", "sessionId"):
            if out.get(alias) is None:
                out.pop(alias, None)
        return out


# --- ScheduleWhen (discriminator "type", camelCase) ---


class AfterMs(_Camel):
    """Fire once, ``ms`` milliseconds from now.

    Attributes:
        ms: Delay in milliseconds from the scheduling moment.
    """

    type: Literal["afterMs"] = "afterMs"
    ms: int


class RunAt(_Camel):
    """Fire once, at a specific UTC epoch-ms instant.

    A timestamp already in the past fires immediately.

    Attributes:
        ms: Target UTC epoch-ms instant.
    """

    type: Literal["runAt"] = "runAt"
    ms: int


class Cron(_Camel):
    """Fire repeatedly on a 5-field cron schedule.

    ``tz`` is an optional IANA timezone name. It is omitted when absent so
    existing cron payloads retain their legacy wire shape.
    """

    type: Literal["cron"] = "cron"
    expr: str
    tz: str | None = None

    @model_serializer(mode="wrap")
    def _drop_none_tz(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if out.get("tz") is None:
            out.pop("tz", None)
        return out


class Interval(_Camel):
    """Fire repeatedly, every ``every_ms`` milliseconds.

    The first fire is one interval from now. Missed windows (downtime,
    pause) are skipped, never backfilled — each fire re-arms from its
    actual fire time, like cron recompute.

    Attributes:
        every_ms: Fixed recurrence interval in milliseconds.
    """

    type: Literal["interval"] = "interval"
    every_ms: int


ScheduleWhen = Annotated[AfterMs | RunAt | Cron | Interval, Field(discriminator="type")]

# Backwards-compat aliases — the underscore spellings were the only way to
# reach these before ARC-109 re-exported them from the package root. Kept so an
# existing `from par_rt_db.wire import _AfterMs` keeps resolving.
_AfterMs = AfterMs
_RunAt = RunAt
_Cron = Cron


class ScheduleInfo(_Camel):
    """A scheduled job's public view (returned by ``listSchedules``).

    ``cron``/``everyMs``/``lastError`` are omitted on the wire when ``None``
    (only interval jobs carry ``everyMs`` — exactly like ``cron``). ``kind`` and
    ``status`` are narrowed to ``Literal`` unions (ARC-004/QA-008) mirroring the
    server's ``ScheduleKind`` / ``ScheduleStatus`` enums.

    ``external`` (2026-09-09 external-claim feature): the attribute is always a
    ``bool`` and decodes tolerantly (absent key → ``False``), but it is omitted
    from the serialized form when ``False`` so an ordinary job's wire shape is
    unchanged.
    """

    id: str
    kind: Literal["oneshot", "cron", "interval"]
    due_at: int
    cron: str | None = None
    every_ms: int | None = None
    tz: str | None = None
    status: Literal["pending", "running", "paused", "error"]
    last_error: str | None = None
    created_at: int
    fired_count: int
    external: bool = False
    #: Cumulative count of recurring-job windows that elapsed before a fire
    #: (e.g. the process was down across one or more fire times). Recurring
    #: jobs skip missed windows by design — this is observability, not a
    #: policy change. Omitted on the wire when 0.
    missed_count: int = 0
    #: Epoch ms of the last fire at which a missed window was detected.
    #: Omitted on the wire when ``None``.
    last_missed_at: int | None = None
    #: ADMIN VIEW ONLY: the minting machine token's id when a machine token
    #: enqueued the job (the admin list's ``?token=`` exact-match filter
    #: targets this column). Absent for system, user, or admin enqueues — and
    #: absent on the wire when ``None`` so the user/WS shape stays
    #: byte-identical (the server flattens it onto the admin rows only).
    enqueuer_token: str | None = None

    @model_serializer(mode="wrap")
    def _drop_none_optional(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        for alias in ("cron", "everyMs", "tz", "lastError", "lastMissedAt", "enqueuerToken"):
            if out.get(alias) is None:
                out.pop(alias, None)
        if not out.get("external"):
            out.pop("external", None)
        if not out.get("missedCount"):
            out.pop("missedCount", None)
        return out


class ClaimedSchedule(_Camel):
    """One externally-claimed job returned by ``POST /api/schedule/claim``.

    Mirrors the server's ``ClaimedSchedule`` (``server/src/protocol.rs``). The
    ``lease_generation`` is the per-job monotonic fencing token: it increments
    on every claim (including re-claims after lease expiry), and the worker's
    complete/retry/fail calls are rejected ``CONFLICT`` once a newer generation
    exists. ``txn`` is the full declarative transaction the worker executes
    externally; ``cron``/``everyMs`` ride along for recurring jobs so a
    ``complete`` can advance the job to its next due instant.
    """

    id: str
    kind: Literal["oneshot", "cron", "interval"]
    due_at: int
    txn: dict[str, Any]
    cron: str | None = None
    every_ms: int | None = None
    tz: str | None = None
    lease_generation: int
    lease_deadline_ms: int

    @model_serializer(mode="wrap")
    def _drop_none_optional(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        for alias in ("cron", "everyMs", "tz"):
            if out.get(alias) is None:
                out.pop(alias, None)
        return out


# --- Bulk ops (ARC-005) ---


class BulkOpAccepted(_Camel):
    """``POST /api/bulk/delete`` acceptance — mirrors the server's
    ``BulkDeleteResponse`` (``server/src/http_api/bulk.rs``). ``state`` is
    always ``"running"`` on accept; the delete then progresses chunk-by-chunk
    in the background. Poll with :meth:`bulk_status`."""

    op_id: str
    matched: int
    state: Literal["running"]


class BulkOpInfo(_Camel):
    """One bulk op's status — mirrors the server's ``BulkStatusResponse``
    (``server/src/http_api/bulk.rs``). ``state`` ∈ ``running``/``complete``/
    ``failed``; ``error`` is present on the wire ONLY when ``failed`` (the
    ``model_serializer`` drops it when ``None``)."""

    id: str
    state: Literal["running", "complete", "failed"]
    matched: int
    deleted: int
    error: str | None = None

    @model_serializer(mode="wrap")
    def _drop_none_optional(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if out.get("error") is None:
            out.pop("error", None)
        return out


# --- Workflows (FM-29) ---


class StepRetry(_Camel):
    """Per-step retry policy. ``max_attempts`` counts TOTAL attempts — the
    first try included. Defaults when a step omits ``retry`` (server side):
    3 attempts, 1s initial backoff doubling to a 60s cap."""

    max_attempts: int
    initial_retry_ms: int = 1_000
    max_retry_ms: int = 60_000


class AwaitSignalSpec(_Camel):
    """An ``awaitSignal`` step's wait declaration: park the run until a signal
    named ``name`` is delivered; ``timeout_ms`` bounds each wait attempt
    (omitted = wait indefinitely, cancel is the escape). ``timeoutMs`` is
    omitted on the wire when ``None``."""

    name: str
    timeout_ms: int | None = None

    @model_serializer(mode="wrap")
    def _drop_none_optional(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if out.get("timeoutMs") is None:
            out.pop("timeoutMs", None)
        return out


class WorkflowStepSpec(_Camel):
    """One workflow step: either an ordinary ``Transaction`` or an
    :class:`AwaitSignalSpec` wait (exactly one — submit-time validation
    enforces it), plus policy. The txn may itself carry schedule/cancelSchedule
    steps. ``txn``/``await_signal``/``retry``/``sleep_before_ms`` are omitted on
    the wire when ``None``.

    ``txn`` is deliberately ``dict[str, Any]`` (the dumped ``Transaction``)
    rather than the ``Transaction`` model itself, keeping the wire layer
    decoupled from the DSL layer (avoids a circular import with
    ``mutation.py``) — same convention as ``_ClientSchedule.txn``."""

    txn: dict[str, Any] | None = None
    await_signal: AwaitSignalSpec | None = None
    retry: StepRetry | None = None
    sleep_before_ms: int | None = None

    @model_serializer(mode="wrap")
    def _drop_none_optional(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        for alias in ("txn", "awaitSignal", "retry", "sleepBeforeMs"):
            if out.get(alias) is None:
                out.pop(alias, None)
        return out


class WorkflowSpec(_Camel):
    """A submitted workflow definition. Stored verbatim per run — a run
    snapshots its spec, so template edits never drift a live run."""

    name: str
    steps: list[WorkflowStepSpec]


# Snake-case wire values (server enum is rename_all = "snake_case"). "waiting"
# is the parked-at-an-awaitSignal-step state (only a delivery, a timeout, or a
# cancel leaves it).
WorkflowStatus = Literal["pending", "running", "waiting", "success", "failed", "cancelled"]

# Lowercase wire values (server OutcomeStatus enum).
OutcomeStatus = Literal["success", "failed"]


class StepOutcome(_Camel):
    """Terminal record for one step: completed successfully, or exhausted its
    retries (``status: "failed"``). Individual retried attempts are NOT
    recorded — the ``attempts`` count carries them. ``error``/``signal`` are
    omitted on the wire when ``None``; ``signal`` carries a delivered
    awaitSignal payload verbatim."""

    step_index: int
    status: OutcomeStatus
    attempts: int
    at: int
    error: str | None = None
    signal: Any | None = None

    @model_serializer(mode="wrap")
    def _drop_none_optional(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        for alias in ("error", "signal"):
            if out.get(alias) is None:
                out.pop(alias, None)
        return out


class WorkflowInfo(_Camel):
    """List/get projection of one run. ``sleep_until``/``last_error``/
    ``waiting_for``/``waited_since``/``started_at``/``finished_at`` are omitted
    on the wire when ``None`` (the wait fields project only while the run is
    parked at an ``awaitSignal`` step)."""

    id: str
    name: str
    status: WorkflowStatus
    current_step: int
    step_count: int
    attempts: int
    sleep_until: int | None = None
    last_error: str | None = None
    waiting_for: str | None = None
    waited_since: int | None = None
    created_at: int
    updated_at: int
    started_at: int | None = None
    finished_at: int | None = None

    @model_serializer(mode="wrap")
    def _drop_none_optional(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        for alias in (
            "sleepUntil",
            "lastError",
            "waitingFor",
            "waitedSince",
            "startedAt",
            "finishedAt",
        ):
            if out.get(alias) is None:
                out.pop(alias, None)
        return out


class WorkflowInfoFull(WorkflowInfo):
    """The ``GET .../{id}`` shape: the info row (flattened on the wire — a
    pydantic subclass models ``#[serde(flatten)]``) plus the per-step outcome
    trail."""

    step_outcomes: list[StepOutcome]


# --- FilterExpr (discriminator "op", lowercase) ---


class _FilterLeaf(_Camel):
    field: str


class _FilterEq(_FilterLeaf):
    op: Literal["eq"] = "eq"
    value: Any


class _FilterNeq(_FilterLeaf):
    op: Literal["neq"] = "neq"
    value: Any


class _FilterGt(_FilterLeaf):
    op: Literal["gt"] = "gt"
    value: Any


class _FilterGte(_FilterLeaf):
    op: Literal["gte"] = "gte"
    value: Any


class _FilterLt(_FilterLeaf):
    op: Literal["lt"] = "lt"
    value: Any


class _FilterLte(_FilterLeaf):
    op: Literal["lte"] = "lte"
    value: Any


class _FilterIn(_FilterLeaf):
    op: Literal["in"] = "in"
    values: list[Any]


class _FilterAnd(_Camel):
    op: Literal["and"] = "and"
    exprs: list[FilterExpr]


class _FilterOr(_Camel):
    op: Literal["or"] = "or"
    exprs: list[FilterExpr]


class _FilterNot(_Camel):
    op: Literal["not"] = "not"
    expr: FilterExpr


class _FilterContains(_FilterLeaf):
    op: Literal["contains"] = "contains"
    value: Any


class _FilterExists(_FilterLeaf):
    op: Literal["exists"] = "exists"


class _FilterOlderThan(_FilterLeaf):
    """Execution-time-relative age predicate (by-query step filters only —
    ``patchByQuery``/``deleteByQuery``): the field's epoch-ms value is strictly
    older than ``now − ms`` with ``now`` read from the engine clock at each
    execution. Read/query filters, ``authorize`` predicates, partial-index
    ``where`` predicates, and computed ``case`` whens reject it (mirrors
    server ``dsl.rs::FilterExpr::OlderThan``)."""

    op: Literal["olderThan"] = "olderThan"
    ms: int


FilterExpr = Annotated[
    (
        _FilterEq
        | _FilterNeq
        | _FilterGt
        | _FilterGte
        | _FilterLt
        | _FilterLte
        | _FilterIn
        | _FilterAnd
        | _FilterOr
        | _FilterNot
        | _FilterContains
        | _FilterExists
        | _FilterOlderThan
    ),
    Field(discriminator="op"),
]


#: Match mode for the ``search`` terminal (FM-30): ``"tsquery"`` (the default —
#: today's full-text behavior, also the behavior when ``mode`` is omitted) or
#: ``"trgm"`` (case-insensitive substring/autocomplete matching over the
#: index's text fields). Mirrors ``server/src/query.rs::SearchMode`` (lowercase
#: wire form); a value outside the set is rejected at parse time.
SearchMode = Literal["tsquery", "trgm"]

#: Tsquery-mode ranking function for ``search`` (wire ``"ts_rank"`` | ``"ts_rank_cd"``).
SearchRankMode = Literal["ts_rank", "ts_rank_cd"]


class SearchQuery(_Camel):
    """Full-text search terminal: ``{index, query, filter?, mode?, snippet?}``.

    ``filter`` is the db-side ``FilterExpr`` (the same type ``.filter()`` and
    ``authorize`` use), narrowing search results server-side. ``mode`` selects
    the match strategy (FM-30): omitted/``"tsquery"`` is today's full-text
    behavior; ``"trgm"`` is substring matching over the index's text fields
    (see ``SearchMode``). ``snippet`` (FM-31) opts each hit into a
    ``_searchSnippet`` field — a server-rendered ``ts_headline`` fragment with
    matched terms wrapped in ``<mark>...</mark>``; tsquery mode only (the
    server rejects it with ``mode="trgm"``). ``query`` honors web search
    operators (FM-31): quoted phrases require adjacency, the bare word ``or``
    unions, and ``-term`` excludes. ``filter``/``mode``/``snippet`` are omitted
    on the wire when ``None`` (mirrors the server's
    ``#[serde(skip_serializing_if = "Option::is_none")]``), so existing
    requests stay byte-identical. ``VectorSearchQuery.filter`` is the same full
    ``FilterExpr`` type.
    """

    index: str
    query: str
    filter: FilterExpr | None = None
    mode: SearchMode | None = None
    snippet: bool | None = None
    # Tsquery-mode ranking function; rejected in trgm mode.
    rank_mode: SearchRankMode | None = None
    # Trgm-mode similarity floor in 0..=1; rejected in tsquery mode.
    min_similarity: float | None = None

    @model_serializer(mode="wrap")
    def _drop_none_optionals(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if out.get("filter") is None:
            out.pop("filter", None)
        if out.get("mode") is None:
            out.pop("mode", None)
        if out.get("snippet") is None:
            out.pop("snippet", None)
        if out.get("rankMode") is None:
            out.pop("rankMode", None)
        if out.get("minSimilarity") is None:
            out.pop("minSimilarity", None)
        return out


class AggregateOp:
    """Lowercase aggregate-op wire tags for the ``aggregate`` terminal.

    Mirrors ``server/src/query.rs::AggregateOp`` (``#[serde(rename_all =
    "lowercase")]``) — the five SQL aggregates this terminal can run. ``count``
    aggregates rows and consumes no aggregate field. A plain class because
    Python's ``Literal`` already gives us the closed domain; this is just the
    canonical string constants.
    """

    SUM = "sum"
    AVG = "avg"
    MIN = "min"
    MAX = "max"
    COUNT = "count"


class HavingCmp(_Camel):
    """Comparison bounds for one ``having`` entry (server ``HavingCmp``).

    Bounds on one name AND together; at least one is required. Numeric
    aggregates only. Unset bounds are omitted on the wire.
    """

    eq: float | None = None
    ne: float | None = None
    gt: float | None = None
    gte: float | None = None
    lt: float | None = None
    lte: float | None = None

    @model_serializer(mode="wrap")
    def _drop_unset_bounds(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        return {k: v for k, v in handler(self).items() if v is not None}


class AggregateSpec(_Camel):
    """Aggregate terminal spec supporting legacy and v2 forms.

    Legacy ``op`` plus boolean ``groupBy`` remains byte-compatible. V2 may
    instead provide an alias-to-operation ``aggregates`` map and a list of
    group fields, but never both ``op`` and ``aggregates``.
    """

    op: Literal["sum", "avg", "min", "max", "count"] | None = None
    aggregates: dict[str, Literal["sum", "avg", "min", "max", "count"]] | None = None
    group_by: bool | list[str] = False
    having: dict[str, HavingCmp] | None = None

    @model_validator(mode="after")
    def _validate_variant(self) -> AggregateSpec:
        if (self.op is None) == (self.aggregates is None):
            raise ValueError("aggregate requires exactly one of op or aggregates")
        if self.aggregates is not None:
            if not self.aggregates:
                raise ValueError("aggregates must not be empty")
            for alias in self.aggregates:
                if not alias or len(alias) > 64 or not alias.replace("_", "").isalnum():
                    raise ValueError("aggregate aliases must match [A-Za-z0-9_]{1,64}")
        if isinstance(self.group_by, list) and not self.group_by:
            raise ValueError("groupBy field list must not be empty")
        return self

    @model_serializer(mode="wrap")
    def _drop_legacy_false_group_by(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if out.get("op") is None:
            out.pop("op", None)
        if out.get("aggregates") is None:
            out.pop("aggregates", None)
        if out.get("groupBy") is False:
            out.pop("groupBy", None)
        if out.get("having") is None:
            out.pop("having", None)
        return out


class AggregateGroup(_Camel):
    """One ``{key, value}`` row from a grouped ``aggregate`` terminal.

    Mirrors ``server/src/query.rs::AggregateGroup`` byte-for-byte (camelCase).
    """

    key: Any
    value: Any


class AggregateMultiGroup(_Camel):
    """One v2 explicit-group aggregate row: ``{keys, values}``."""

    keys: list[Any]
    values: dict[str, Any]


class AggregateGroupsTruncated(_Camel):
    """A grouped aggregate result that hit the ``MAX_TAKE`` group cap:
    ``{"groups": [...], "truncated": true}``. Under the cap the result stays a
    bare array, so a plain list means "not truncated"."""

    groups: list[Any]
    truncated: bool = True


class LookupSpec(BaseModel):
    """One entry of ``Query.lookups``: a server-side lookup expansion spec.

    Mirrors ``server/src/query/lookup.rs``'s ``LookupSpec`` byte-for-byte
    (camelCase, ``deny_unknown_fields``; ``as`` renamed from the Rust keyword —
    the wire key is the raw ``as``, the Python attribute is ``as_`` via the
    alias). ``cap`` is omitted on the wire when ``None`` (mirrors the server's
    ``skip_serializing_if = "Option::is_none"``). ``field`` must be declared
    ``Id``/``Optional<Id>``/``Array<Id>`` with ``Id.table == table`` — enforced
    at query compile time (engine side), not parse time, so a bad ``cap`` or
    table keeps its wire shape until the engine rejects it with the corpus-pinned
    error code.
    """

    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    field: str
    table: str
    as_: str = Field(alias="as")
    cap: int | None = None

    @model_serializer(mode="wrap")
    def _drop_none_cap(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if out.get("cap") is None:
            out.pop("cap", None)
        return out


class VectorSearchQuery(_Camel):
    """Vector-similarity terminal: ``{index, vector, limit, filter?}``.

    ``filter`` is the db-side ``FilterExpr`` (the same type ``.filter()``,
    ``authorize``, and ``SearchQuery`` use), narrowing vector-search results
    server-side. It is omitted on the wire when ``None`` (mirrors the server's
    ``#[serde(skip_serializing_if = "Option::is_none")]``), so existing requests
    stay byte-identical. Mirrors ``SearchQuery.filter`` exactly.
    """

    index: str
    vector: list[float]
    limit: int
    filter: FilterExpr | None = None

    @model_serializer(mode="wrap")
    def _drop_none_filter(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if out.get("filter") is None:
            out.pop("filter", None)
        return out


class HybridSearchQuery(_Camel):
    """Hybrid search terminal: ``{query, vector, limit, searchIndex?, vectorIndex?, k?}``.

    Fuses full-text (``search``) and vector (``vectorSearch``) ranking over the
    same table via Reciprocal Rank Fusion (RRF). The table must declare BOTH a
    search index (tsvector) and a vector index. ``search_index``/``vector_index``
    optionally name the indexes (auto-selected server-side when ``None``); ``k``
    is the RRF constant (default 60). Mirrors
    ``server/src/query.rs::HybridSearchQuery`` byte-for-byte (camelCase,
    ``extra='forbid'``). The optional fields are omitted on the wire when
    ``None`` (mirrors the server's ``Option::is_none`` skip rule).
    """

    query: str
    vector: list[float]
    limit: int
    search_index: str | None = None
    vector_index: str | None = None
    k: int | None = None

    @model_serializer(mode="wrap")
    def _drop_none_optionals(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        for alias in ("searchIndex", "vectorIndex", "k"):
            if out.get(alias) is None:
                out.pop(alias, None)
        return out


# --- ClientMessage (client -> server WS vocabulary; discriminator "type") ---
#
# Mirrors ``server/src/protocol.rs::ClientMessage`` (the ``#[serde(tag = "type",
# rename_all = "camelCase", deny_unknown_fields)]`` enum). ``extra="forbid"`` is
# inherited from ``_Camel``. ``query``/``txn`` are deliberately ``dict[str, Any]``
# rather than ``Query``/``Transaction`` so the wire layer stays decoupled from the
# DSL layer (avoids a circular import with ``query.py``/``mutation.py``) and so
# future DSL extensions pass through unchanged until they're re-serialized.


class _ClientAuth(_Camel):
    type: Literal["auth"] = "auth"
    # SEC-001 phase 2: optional — a browser dashboard authenticates over `/sync`
    # from the HttpOnly cookie, sending only `db`. CLI/SDK/machine tokens still
    # send `token`; backward-compatible. Omitted on the wire when None, mirroring
    # the server/rust `skip_serializing_if = "Option::is_none"`.
    token: str | None = None
    db: str
    # ARC-013: the protocol version this client speaks. Absent ⇒ version 1. A
    # value greater than the server's ``PROTOCOL_VERSION`` is rejected with
    # ``UNSUPPORTED_PROTOCOL``. Omitted on the wire when ``None``, mirroring
    # the server/rust ``skip_serializing_if = "Option::is_none"``.
    protocol_version: int | None = None

    @model_serializer(mode="wrap")
    def _drop_none_token(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if out.get("token") is None:
            out.pop("token", None)
        if out.get("protocolVersion") is None:
            out.pop("protocolVersion", None)
        return out


class _ClientSubscribe(_Camel):
    type: Literal["subscribe"] = "subscribe"
    query_id: str
    query: dict[str, Any]


class _ClientUnsubscribe(_Camel):
    type: Literal["unsubscribe"] = "unsubscribe"
    query_id: str


class _ClientMutate(_Camel):
    type: Literal["mutate"] = "mutate"
    mut_id: str
    idempotency_key: str | None = None
    txn: dict[str, Any]

    @field_validator("txn")
    @classmethod
    def _validate_transaction(cls, value: dict[str, Any]) -> dict[str, Any]:
        from .mutation import Transaction

        Transaction.model_validate(value)
        return value

    @model_serializer(mode="wrap")
    def _drop_idempotency_when_none(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if out.get("idempotencyKey") is None:
            out.pop("idempotencyKey", None)
        return out


class _ClientSchedule(_Camel):
    """2026-09-09 external-claim feature: ``external`` flags the job as never
    internally executed — an application worker claims it via
    ``POST /api/schedule/claim`` and finalizes it with the returned
    ``leaseGeneration`` fencing token. Omitted on the wire when ``None``
    (mirrors the server's ``skip_serializing_if = "Option::is_none"``)."""

    type: Literal["schedule"] = "schedule"
    schedule_id: str
    when: ScheduleWhen
    txn: dict[str, Any]
    external: bool | None = None

    @model_serializer(mode="wrap")
    def _drop_none_external(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if out.get("external") is None:
            out.pop("external", None)
        return out


class _ClientCancelSchedule(_Camel):
    type: Literal["cancelSchedule"] = "cancelSchedule"
    schedule_id: str
    id: str


class _ClientPauseSchedule(_Camel):
    type: Literal["pauseSchedule"] = "pauseSchedule"
    schedule_id: str
    id: str


class _ClientResumeSchedule(_Camel):
    type: Literal["resumeSchedule"] = "resumeSchedule"
    schedule_id: str
    id: str


class _ClientListSchedules(_Camel):
    type: Literal["listSchedules"] = "listSchedules"
    schedule_id: str


class _ClientStartWorkflow(_Camel):
    """FM-29 start a workflow run. ``spec`` snapshots the definition."""

    type: Literal["startWorkflow"] = "startWorkflow"
    workflow_id: str
    spec: WorkflowSpec


class _ClientCancelWorkflow(_Camel):
    """FM-29 cancel a pending/running workflow run by id."""

    type: Literal["cancelWorkflow"] = "cancelWorkflow"
    workflow_id: str
    id: str


class _ClientSignalWorkflow(_Camel):
    """Deliver a named signal to a waiting run (``awaitSignal`` steps). The
    reply reuses ``workflowAck``. ``payload`` (the value handed to the step
    outcome's ``signal``) is omitted on the wire when ``None``."""

    type: Literal["signalWorkflow"] = "signalWorkflow"
    workflow_id: str
    id: str
    name: str
    payload: Any | None = None

    @model_serializer(mode="wrap")
    def _drop_none_payload(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if out.get("payload") is None:
            out.pop("payload", None)
        return out


class _ClientListWorkflows(_Camel):
    """FM-29 list runs, newest first. ``status`` is omitted on the wire when
    ``None`` (no filter)."""

    type: Literal["listWorkflows"] = "listWorkflows"
    workflow_id: str
    status: WorkflowStatus | None = None

    @model_serializer(mode="wrap")
    def _drop_none_status(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if out.get("status") is None:
            out.pop("status", None)
        return out


class _ClientPing(_Camel):
    type: Literal["ping"] = "ping"


class _ClientPresence(_Camel):
    """ENH-015 join a presence room. ``state`` is omitted on the wire when
    ``None`` (mirrors the server's ``skip_serializing_if = "Option::is_none"``)."""

    type: Literal["presence"] = "presence"
    room: str
    state: Any | None = None

    @model_serializer(mode="wrap")
    def _drop_none_state(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if out.get("state") is None:
            out.pop("state", None)
        return out


class _ClientPresenceState(_Camel):
    """ENH-015 broadcast updated presence state for this connection in ``room``.

    ``ttl_ms`` (ENH-015 follow-up) arms a per-state expiry; omitted on the wire
    when ``None`` (the server clears ``state`` to ``null`` ``ttlMs`` after the
    last refresh; the member stays)."""

    type: Literal["presenceState"] = "presenceState"
    room: str
    state: Any
    ttl_ms: int | None = None

    @model_serializer(mode="wrap")
    def _drop_none_ttl(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if out.get("ttlMs") is None:
            out.pop("ttlMs", None)
        return out


class _ClientLeavePresence(_Camel):
    """ENH-015 leave a presence room."""

    type: Literal["leavePresence"] = "leavePresence"
    room: str


class _ClientFeedSubscribe(_Camel):
    """Open (or resume) a change-feed push channel. ``since``, ``feedEpoch``
    and ``tables`` are omitted on the wire when ``None``/empty (mirrors the
    server's ``skip_serializing_if``)."""

    type: Literal["feedSubscribe"] = "feedSubscribe"
    feed_id: str
    since: int | None = None
    feed_epoch: str | None = None
    tables: list[str] = []

    @model_serializer(mode="wrap")
    def _drop_defaults(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        for alias in ("since", "feedEpoch"):
            if out.get(alias) is None:
                out.pop(alias, None)
        if out.get("tables") == []:
            out.pop("tables", None)
        return out


class _ClientFeedAck(_Camel):
    """Acknowledge every op with ``seq <= seq`` on feed ``feed_id``."""

    type: Literal["feedAck"] = "feedAck"
    feed_id: str
    seq: int


class _ClientFeedUnsubscribe(_Camel):
    type: Literal["feedUnsubscribe"] = "feedUnsubscribe"
    feed_id: str


ClientMessage = Annotated[
    (
        _ClientAuth
        | _ClientSubscribe
        | _ClientUnsubscribe
        | _ClientMutate
        | _ClientSchedule
        | _ClientCancelSchedule
        | _ClientPauseSchedule
        | _ClientResumeSchedule
        | _ClientListSchedules
        | _ClientStartWorkflow
        | _ClientCancelWorkflow
        | _ClientSignalWorkflow
        | _ClientListWorkflows
        | _ClientPresence
        | _ClientPresenceState
        | _ClientLeavePresence
        | _ClientFeedSubscribe
        | _ClientFeedAck
        | _ClientFeedUnsubscribe
        | _ClientPing
    ),
    Field(discriminator="type"),
]


# --- PresenceMember (ENH-015; mirrors server protocol.rs::PresenceMember) ----
#
# One entry in a presence room's member list. ``connectionId`` is the opaque,
# unique-per-session key; ``user`` carries display identity; ``state`` is an
# opaque client-supplied blob (always present on the wire — ``None`` serializes
# as JSON ``null``, mirroring the server's ``serde_json::Value`` which has no
# notion of absence).


class PresenceMember(_Camel):
    """One entry in a presence room's member list.

    Attributes:
        connection_id: The opaque, unique-per-session key.
        user: Display identity for this member.
        state: Opaque client-supplied blob. Always present on the wire —
            ``None`` serializes as JSON ``null``, mirroring the server's
            ``serde_json::Value`` which has no notion of absence.
    """

    connection_id: str
    user: AuthedUser
    state: Any


# --- ServerMessage (server -> client WS vocabulary; discriminator "type") ---
#
# Mirrors ``server/src/protocol.rs::ServerMessage`` (the ``#[serde(tag = "type",
# rename_all = "camelCase", rename_all_fields = "camelCase")]`` enum). The Rust
# enum does not set ``deny_unknown_fields`` at the top level, but each leaf
# struct derives it, so inheriting ``extra="forbid"`` from ``_Camel`` keeps the
# leaf shapes tight; validation routes through ``TypeAdapter(ServerMessage)``
# because the alias itself has no ``model_validate``. An unrecognized ``type``
# still raises ``pydantic.ValidationError`` from ``TypeAdapter`` — tolerance of
# a forward-compatible/unknown frame is implemented by the caller
# (``ws_client._read_loop``), not by this type, matching the other four clients.
# Embedded errors are the ``{code, message, retryAfter?}`` envelope (a small
# ``_ErrorEnvelope`` model), not ``RtDbError`` (which is an Exception).
# ``queryUpdate.result`` and ``mutateOk.results[]`` are opaque JSON (``object`` /
# ``list[object]``); the untagged ``QueryResult`` parsing happens in Task 9.


class _ErrorEnvelope(_Camel):
    """The ``{code, message, retryAfter?}`` body embedded in WS error frames."""

    code: str
    message: str
    retry_after: int | None = Field(default=None, alias="retryAfter")

    @model_serializer(mode="wrap")
    def _drop_retry_after(
        self, handler: SerializerFunctionWrapHandler, info: SerializationInfo
    ) -> dict[str, Any]:
        out = handler(self)
        if self.retry_after is None:
            out.pop("retryAfter" if info.by_alias else "retry_after", None)
        return out


class BatchMutateOutcome(_Camel):
    """One slot of a ``POST /api/mutate-batch`` response."""

    ok: bool
    results: list[Any] | None = None
    error: _ErrorEnvelope | None = None

    @model_serializer(mode="wrap")
    def _drop_optional(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if out.get("results") is None:
            out.pop("results", None)
        if out.get("error") is None:
            out.pop("error", None)
        return out


class BatchQueryOutcome(_Camel):
    """One slot of a ``POST /api/query-batch`` response.

    Exactly one of ``result`` / ``error`` accompanies ``ok``: an ok slot is
    ``{ok: true, result: ...}``; an errored slot is ``{ok: false, error: {...}}``
    (``result``/``error`` are omitted on the wire when ``None``). ``result`` is
    the untagged ``QueryResult`` — decode it per-query with
    ``query.parse_result(model, terminal, outcome.result)``. Mirrors
    ``server/src/http_api.rs::BatchQueryOutcome`` and ``rust-client``'s wire type.
    """

    ok: bool
    result: object | None = None
    error: _ErrorEnvelope | None = None

    @model_serializer(mode="wrap")
    def _drop_optional(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        """Drop ``result``/``error`` when ``None`` — the wire contract is
        omit-when-None (an ok slot carries no ``error`` key; an errored slot
        no ``result`` key), matching ``BatchMutateOutcome`` above."""
        out = handler(self)
        if out.get("result") is None:
            out.pop("result", None)
        if out.get("error") is None:
            out.pop("error", None)
        return out


# --- F7 change feed (GET /api/db/{db}/changes) ---


class ChangeOp(_Camel):
    """One committed document op from the per-db change log.

    ``doc`` is the post-image and is JSON ``null`` (never omitted) for
    ``delete`` ops and migrate-backfill ops. ``kind`` is ``OpKind``'s
    lowercase wire form. Mirrors ``server/src/protocol.rs::ChangeOp``.
    """

    seq: int
    table: str
    doc_id: str
    kind: Literal["insert", "patch", "replace", "delete", "upsert"]
    doc: Any | None = None
    ts: int


class ChangeFeedResponse(_Camel):
    """``GET /api/db/{db}/changes`` response.

    ``next_seq`` is the last returned op's ``seq`` when the row or byte bound cut the page;
    otherwise the log is exhausted up to ``head`` and ``next_seq == head``, so
    the consumer loop ``while next_seq < head`` stays live on filtered and
    tail pages. ``log_id`` identifies the log instance — a change means the
    db was restored/rewound and the consumer must resync: request with no
    ``since``, keep ``head``, re-read the data, then resume from that ``head``. Mirrors
    ``server/src/protocol.rs::ChangeFeedResponse``.
    """

    ops: list[ChangeOp]
    next_seq: int
    head: int
    log_id: str


class _ServerAuthOk(_Camel):
    type: Literal["authOk"] = "authOk"
    user: AuthedUser
    # ARC-013: the server's ``PROTOCOL_VERSION``, present only when this
    # client's ``auth`` frame carried ``protocolVersion``. Omitted on the wire
    # when ``None`` (mirrors server/rust ``skip_serializing_if``).
    protocol_version: int | None = None

    @model_serializer(mode="wrap")
    def _drop_none_protocol_version(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if out.get("protocolVersion") is None:
            out.pop("protocolVersion", None)
        return out


class _ServerAuthErr(_Camel):
    type: Literal["authErr"] = "authErr"
    error: _ErrorEnvelope


class _ServerProtocolErr(_Camel):
    """A protocol violation on an authenticated connection; the socket then
    closes with 4400. Not a credential failure."""

    type: Literal["protocolErr"] = "protocolErr"
    error: _ErrorEnvelope


class _ServerQueryUpdate(_Camel):
    type: Literal["queryUpdate"] = "queryUpdate"
    query_id: str
    result: object  # untagged QueryResult; parsed by query.py (Task 9)


class _ServerMutateOk(_Camel):
    type: Literal["mutateOk"] = "mutateOk"
    mut_id: str
    results: list[object]


class _ServerMutateErr(_Camel):
    type: Literal["mutateErr"] = "mutateErr"
    mut_id: str
    error: _ErrorEnvelope


class _ServerSubscribeErr(_Camel):
    type: Literal["subscribeErr"] = "subscribeErr"
    query_id: str
    error: _ErrorEnvelope


class _ServerScheduleOk(_Camel):
    type: Literal["scheduleOk"] = "scheduleOk"
    schedule_id: str
    id: str


class _ServerScheduleErr(_Camel):
    type: Literal["scheduleErr"] = "scheduleErr"
    schedule_id: str
    error: _ErrorEnvelope


class _ServerScheduleAck(_Camel):
    type: Literal["scheduleAck"] = "scheduleAck"
    schedule_id: str
    ok: bool
    error: _ErrorEnvelope | None = None

    @model_serializer(mode="wrap")
    def _drop_error_when_none(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if out.get("error") is None:
            out.pop("error", None)
        return out


class _ServerListSchedulesOk(_Camel):
    type: Literal["listSchedulesOk"] = "listSchedulesOk"
    schedule_id: str
    schedules: list[ScheduleInfo]


class _ServerStartWorkflowOk(_Camel):
    """FM-29 run accepted — carries the re-read row's info projection."""

    type: Literal["startWorkflowOk"] = "startWorkflowOk"
    workflow_id: str
    info: WorkflowInfo


class _ServerStartWorkflowErr(_Camel):
    """FM-29 the start op (and listWorkflows failures) were rejected. The
    server types list failures as this same frame — there is no distinct
    list-error frame."""

    type: Literal["startWorkflowErr"] = "startWorkflowErr"
    workflow_id: str
    error: _ErrorEnvelope


class _ServerWorkflowAck(_Camel):
    """FM-29 reply to cancelWorkflow AND signalWorkflow (a failed delivery —
    unknown run, not waiting, name mismatch — arrives as ``ok: false`` plus the
    error envelope). ``error`` is omitted on the wire when ``ok``."""

    type: Literal["workflowAck"] = "workflowAck"
    workflow_id: str
    ok: bool
    error: _ErrorEnvelope | None = None

    @model_serializer(mode="wrap")
    def _drop_error_when_none(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        if out.get("error") is None:
            out.pop("error", None)
        return out


class _ServerListWorkflowsOk(_Camel):
    type: Literal["listWorkflowsOk"] = "listWorkflowsOk"
    workflow_id: str
    workflows: list[WorkflowInfo]


class _ServerPresenceSnapshot(_Camel):
    """ENH-015 fan-out of a room's current member list (server→client)."""

    type: Literal["presenceSnapshot"] = "presenceSnapshot"
    room: str
    members: list[PresenceMember]


class _ServerPresenceDelta(_Camel):
    """Incremental alternative to ``presenceSnapshot`` (server→client), sent
    only to a connection that negotiated ``protocolVersion >= 3`` after that
    connection's first full snapshot for the room. ``seq`` is a per-room
    monotonic counter proving delta-to-delta contiguity (a snapshot carries no
    ``seq``, so the snapshot→first-delta transition is not itself verifiable).
    Empty buckets are omitted from the wire — the all-empty delta serializes
    byte-exactly as ``{"type":"presenceDelta","room":...,"seq":...}``,
    mirroring the server's ``skip_serializing_if = "Vec::is_empty"``."""

    type: Literal["presenceDelta"] = "presenceDelta"
    room: str
    seq: int
    joined: list[PresenceMember] = []
    left: list[str] = []
    state_changed: list[PresenceMember] = []

    @model_serializer(mode="wrap")
    def _drop_empty_buckets(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        for alias in ("joined", "left", "stateChanged"):
            if out.get(alias) == []:
                out.pop(alias, None)
        return out


class _ServerPresenceErr(_Camel):
    """ENH-015 the server rejected a presence op for ``room``."""

    type: Literal["presenceErr"] = "presenceErr"
    room: str
    error: _ErrorEnvelope


class _ServerFeedEvents(_Camel):
    """A page of change-feed ops (server→client). The first frame after a
    ``feedSubscribe`` always arrives, possibly with empty ``ops``. Dedupe key
    is ``(feed_epoch, op.seq)``."""

    type: Literal["feedEvents"] = "feedEvents"
    feed_id: str
    feed_epoch: str
    ops: list[ChangeOp]
    head: int


class _ServerFeedErr(_Camel):
    """Terminal error for one feed (``CURSOR_EXPIRED`` means resync over HTTP)."""

    type: Literal["feedErr"] = "feedErr"
    feed_id: str
    error: _ErrorEnvelope


class _ServerPong(_Camel):
    type: Literal["pong"] = "pong"


ServerMessage = Annotated[
    (
        _ServerAuthOk
        | _ServerAuthErr
        | _ServerProtocolErr
        | _ServerQueryUpdate
        | _ServerMutateOk
        | _ServerMutateErr
        | _ServerSubscribeErr
        | _ServerScheduleOk
        | _ServerScheduleErr
        | _ServerScheduleAck
        | _ServerListSchedulesOk
        | _ServerStartWorkflowOk
        | _ServerStartWorkflowErr
        | _ServerWorkflowAck
        | _ServerListWorkflowsOk
        | _ServerPresenceSnapshot
        | _ServerPresenceDelta
        | _ServerPresenceErr
        | _ServerFeedEvents
        | _ServerFeedErr
        | _ServerPong
    ),
    Field(discriminator="type"),
]
