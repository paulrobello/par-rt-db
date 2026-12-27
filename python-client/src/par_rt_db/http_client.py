"""One-shot HTTP client for par-rt-db. ``Authorization: Bearer <token>`` on private routes.

The sync HTTP surface — the python port of ``rust-client/src/http.rs``'s
``RtDbHttpClient``. Mirrors the rust-client's data plane (``POST /api/query`` /
``POST /api/mutate``), storage (``POST /api/storage/{db}`` raw-body upload,
``DELETE``, ``GET .../metadata``, public serve URL), and admin control plane
(``POST /admin/...``, ``GET /admin/...``, ``POST /admin/db/{db}/...``). Routes,
request bodies, and response shapes are identical to the rust-client; only the
method names are snake_cased to match Python convention.

The reactive WebSocket client (``/sync``) ships as ``par_rt_db.ws_client``
(``pip install par-rt-db[ws]``); this module is sync-only and depends only on
``httpx``.

``httpx`` is an optional dependency (``pip install par-rt-db[http]``); it is
imported lazily inside ``RtDbHttpClient.__init__`` so that importing this module
or ``par_rt_db`` without the ``[http]`` extra does not fail. The error surfaces
only when a caller actually constructs the client without httpx installed.

Token convention (same as rust-client): the bearer passed to the constructor is
sent on every call. For admin methods, construct the client with the instance
admin key as the token; for data-plane methods, construct it with a per-db
machine token (or OAuth session token).

Architecture (ARC-108): the admin methods on this class are thin façades that
delegate to the shared request-description layer in :mod:`par_rt_db.admin` —
each method builds an :class:`~par_rt_db.admin._AdminRequest` via an ``_op_*``
builder and hands it to a :class:`~par_rt_db.admin._SyncAdminExecutor` over this
client's ``httpx.Client``. The admin surface therefore exists in exactly one
place (the builders) rather than being duplicated across the sync/async ×
data-plane/admin clients. New admin surface should be added to the canonical
:class:`par_rt_db.admin.RtDbAdminClient`; the methods here remain for backward
compatibility. The response models are defined once in
:mod:`par_rt_db.admin_models` and re-exported below so every existing
``from par_rt_db.http_client import <Model>`` resolves to the same class object
as ``from par_rt_db import <Model>`` (locked down by
``test_http_client.py::test_top_level_minted_token_is_http_client_minted_token``).
"""

from __future__ import annotations

from collections.abc import Generator, Iterable, Iterator, Mapping
from contextlib import contextmanager
from typing import IO, TYPE_CHECKING, Any
from urllib.parse import quote

from pydantic import TypeAdapter

from ._admin_ops_work import _op_bulk_delete, _op_bulk_status
from ._http_common import _HttpClientBase, grant_body, grant_segment
from .admin import (
    _op_admin_mutate,
    _op_admin_query,
    _op_admins_add,
    _op_admins_list,
    _op_admins_remove,
    _op_allowlist_add,
    _op_allowlist_list,
    _op_allowlist_remove,
    _op_backup_now,
    _op_create_db,
    _op_db_stats,
    _op_delete_backup,
    _op_delete_db,
    _op_download_backup,
    _op_export_db,
    _op_get_config,
    _op_get_json_schema,
    _op_get_schema,
    _op_import_db,
    _op_import_db_stream,
    _op_list_backups,
    _op_list_dbs,
    _op_list_tokens,
    _op_metrics,
    _op_migrate_schema,
    _op_mint_token,
    _op_ops_recent,
    _op_patch_config,
    _op_presence_rooms,
    _op_push_schema,
    _op_restore_backup,
    _op_revoke_token,
    _op_update_token,
    _require_json_object,
    _SyncAdminExecutor,
)
from .admin_models import (
    _STEP_RESULT_ADAPTER,
    _UNSET,
    AdminMember,
    AuditEntry,
    CastFailure,
    ConfigResponse,
    DbStats,
    DbSubCounters,
    DirectiveReport,
    EnrollResult,
    FileMetadata,
    HostCapability,
    HotConfig,
    HotConfigPatch,
    HotSources,
    InsertRule,
    LatencyStats,
    MetricsSnapshot,
    MigrateResult,
    MintedToken,
    OpEvent,
    PresenceRoomInspect,
    PresenceRoomsResponse,
    SampleChange,
    SchemaHistoryEntry,
    SchemaHistorySummary,
    SessionInfo,
    ShareGrant,
    SignedUrl,
    SubscriptionInfo,
    SubscriptionsPrincipal,
    SubscriptionsResponse,
    TableStat,
    TokenInfo,
    UploadResult,
    Webhook,
    WebhookDelivery,
)
from .errors import ErrorCode, RtDbError
from .migration import Directive, MigrateRequest
from .mutation import StepResult, Transaction
from .query import Query, TableQuery, _terminal_of, parse_result
from .schema import SchemaDef
from .wire import (
    PROTOCOL_VERSION,
    AuthedUser,
    BatchMutateOutcome,
    BatchQueryOutcome,
    BulkOpAccepted,
    BulkOpInfo,
    ChangeFeedResponse,
    ClaimedSchedule,
    FilterExpr,
    ScheduleInfo,
    ScheduleWhen,
    WorkflowInfo,
    WorkflowSpec,
    WorkflowStatus,
)

if TYPE_CHECKING:
    import httpx


# Re-exports: admin response models are canonically defined in
# :mod:`par_rt_db.admin_models` but are re-exported here for backward
# compatibility (existing ``from par_rt_db.http_client import <Model>`` imports
# must resolve to the same class object — see ARC-108). ``__all__`` declares the
# full public surface so linters do not flag these as unused.
__all__ = [
    "RtDbHttpClient",
    # storage models (defined here)
    "UploadResult",
    "FileMetadata",
    "SignedUrl",
    "ShareGrant",
    # admin response models (re-exported from .admin_models for backward compat)
    "AdminMember",
    "AuditEntry",
    "CastFailure",
    "ConfigResponse",
    "DbStats",
    "DbSubCounters",
    "DirectiveReport",
    "EnrollResult",
    "HotConfig",
    "HotConfigPatch",
    "HotSources",
    "HostCapability",
    "InsertRule",
    "LatencyStats",
    "MetricsSnapshot",
    "MigrateResult",
    "MintedToken",
    "OpEvent",
    "PresenceRoomInspect",
    "PresenceRoomsResponse",
    "SampleChange",
    "SchemaHistoryEntry",
    "SchemaHistorySummary",
    "SessionInfo",
    "SubscriptionInfo",
    "SubscriptionsPrincipal",
    "SubscriptionsResponse",
    "TableStat",
    "TokenInfo",
    "Webhook",
    "WebhookDelivery",
]


# The storage models (``UploadResult``/``FileMetadata``/``SignedUrl``) were
# moved to :mod:`par_rt_db.admin_models` (the admin file-storage surface needs
# ``FileMetadata`` in :mod:`par_rt_db.admin`, which cannot import this module).
# They are re-exported via the import above so every existing
# ``from par_rt_db.http_client import FileMetadata`` keeps resolving to the same
# class object, and remain listed in ``__all__`` below.


# ``list[...]`` aliases need a TypeAdapter to validate at runtime.
# ``_STEP_RESULT_ADAPTER`` is imported from :mod:`par_rt_db.admin_models` (one
# shared adapter across the data-plane and admin clients).
_SCHEDULES_ADAPTER = TypeAdapter(list[ScheduleInfo])
_CLAIMED_ADAPTER = TypeAdapter(list[ClaimedSchedule])
_WORKFLOWS_ADAPTER = TypeAdapter(list[WorkflowInfo])
_BATCH_ADAPTER = TypeAdapter(list[BatchQueryOutcome])


class RtDbHttpClient(_HttpClientBase):
    """Sync one-shot HTTP client. Data plane + storage + admin control plane.

    Construct with a per-db machine token for data-plane/storage calls, or with
    the instance admin key for admin calls (same bearer-everywhere convention as
    the rust-client). Use as a context manager to close the underlying
    ``httpx.Client``::

        with RtDbHttpClient(url, db, token) as c:
            doc = c.get("items", "i1", model=Item)

    Reactive WebSocket (``/sync``) is NOT provided here — it is a separate async
    surface tracked as a follow-on plan.

    The admin methods (``create_db`` / ``push_schema`` / ``mint_token`` / ...)
    are thin façades over the shared admin request layer in
    :mod:`par_rt_db.admin`; the canonical, full-surface admin client is
    :class:`par_rt_db.admin.RtDbAdminClient`. The methods here remain for
    backward compatibility — behavior, signatures, and return types are
    identical.
    """

    def __init__(
        self,
        url: str,
        db: str,
        token: str,
        *,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        try:
            import httpx as _httpx
        except ImportError as e:  # pragma: no cover - exercised when [http] absent
            raise ImportError(
                "httpx is required for RtDbHttpClient: install with `pip install par-rt-db[http]`"
            ) from e
        base = url.rstrip("/")
        self._httpx = _httpx
        self._client: httpx.Client = _httpx.Client(
            base_url=base,
            headers={
                "Authorization": f"Bearer {token}",
                # ARC-013: lets the server diagnose/reject a version mismatch
                # instead of a generic 400 from `deny_unknown_fields`.
                "X-Rtdb-Protocol": str(PROTOCOL_VERSION),
            },
            transport=transport,
        )
        self._base = base
        self._db = db
        self._token = token
        self._admin_executor = _SyncAdminExecutor(self._client)

    # --- lifecycle ---

    def close(self) -> None:
        """Close the underlying ``httpx.Client``."""
        self._client.close()

    def __enter__(self) -> RtDbHttpClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # --- data plane: query (machine token) ---

    def run(self, query: Query | TableQuery, *, model: type = dict) -> Any:
        """``POST /api/query`` → parse the result by the query's terminal.

        The terminal is inferred from ``query`` (see ``_terminal_of``); pass a
        ``Query`` built with the matching terminal so the inferred shape
        matches what you expect.

        Args:
            query: The built ``Query`` or a ``TableQuery`` (built automatically).
            model: Narrows each document — ``dict`` (default) returns raw
                dicts, a pydantic ``BaseModel`` subclass validates each doc,
                and ``int``/``str``/``float``/``Any`` cover the scalar results
                of ``count``/``aggregate``/``distinct``.

        Returns:
            The query result shaped by its terminal (see ``model``).

        Raises:
            RtDbError: Any non-200 response envelope from the server.
        """
        built = query.build() if isinstance(query, TableQuery) else query
        body = {"db": self._db, "query": built.model_dump(by_alias=True, mode="json")}
        resp = self._send("POST", "/api/query", json=body)
        result = resp.json()["result"]
        return parse_result(model, _terminal_of(built), result)

    # ``query`` is the ergonomic alias for ``run`` (matches ts-client naming).
    query = run

    def get(self, table: str, id: str, *, model: type = dict) -> Any:
        """Point read: ``{table, get:id}`` → ``model | None``."""
        return self.run(TableQuery(table).get(id), model=model)

    def find_one_by_index(
        self,
        table: str,
        index: str,
        value: Any,
        *,
        model: type = dict,
    ) -> Any:
        """Single-doc lookup on ``index`` via the ``first`` terminal.

        Returns at most one doc (``None`` if no match); on a unique index this
        is exactly-one semantics, on a non-unique index it picks one
        deterministically. Mirrors ``rust-client``'s ``find_one_by_index``.
        """
        q = TableQuery(table).with_index(index).eq(value).first()
        return self.run(q, model=model)

    # --- data plane: mutate (machine token) ---

    def mutate(
        self,
        txn: Transaction,
        *,
        idempotency_key: str | None = None,
    ) -> list[StepResult]:
        """``POST /api/mutate`` → one ``StepResult`` per step.

        Args:
            txn: The transaction to apply atomically.
            idempotency_key: Optional server-side dedup key for a retried
                mutate; omitted from the body when ``None`` (matches the
                server's ``skip_serializing_if`` rule).

        Returns:
            One ``StepResult`` per step, in step order.

        Raises:
            RtDbError: Any non-200 response envelope (the txn rolled back).
        """
        body: dict[str, Any] = {
            "db": self._db,
            "txn": txn.model_dump(by_alias=True, mode="json"),
        }
        if idempotency_key is not None:
            body["idempotencyKey"] = idempotency_key
        resp = self._send("POST", "/api/mutate", json=body)
        results = resp.json()["results"]
        return [_STEP_RESULT_ADAPTER.validate_python(r) for r in results]

    def upsert_by_index(
        self,
        table: str,
        index: str,
        value: Any,
        insert: dict[str, Any],
        patch: dict[str, Any],
    ) -> StepResult:
        """One-step upsert by index-field value.

        Builds a single-step transaction that matches ``value`` on ``index`` —
        match → ``patch``, no match → ``insert`` — and runs it. Returns the
        resulting doc id and ``inserted`` flag (the ``StepResult::Upsert`` shape
        in rust-client). Surfaces ``PRECONDITION_FAILED`` if more than one doc
        matches rather than retrying (not a transient conflict).
        """
        from .mutation import Mutation

        txn = Mutation.builder().upsert(table, index, [value], insert, patch).build()
        results = self.mutate(txn)
        if not results:
            raise RtDbError(ErrorCode.INTERNAL, "upsert returned no result")
        return results[0]

    # --- data plane: scheduling (POST /api/schedule*) ---

    def schedule(
        self,
        txn: Transaction,
        when: ScheduleWhen,
        *,
        external: bool = False,
    ) -> str:
        """``POST /api/schedule`` → the new schedule's id.

        ``when`` is a ``ScheduleWhen`` (``AfterMs``/``RunAt``/``Cron``/
        ``Interval``, imported from the package root — ``from par_rt_db import
        AfterMs``). One-shot jobs past due run immediately; recurring jobs
        (cron/interval) skip missed windows (server-side semantics).

        ``external=True`` creates an external-claim job (2026-09-09): the job is
        never executed by the server's internal scheduler — a worker claims it
        via :meth:`claim_schedules` and finalizes it with the returned
        ``leaseGeneration`` fencing token.
        """
        body: dict[str, Any] = {
            "db": self._db,
            "when": when.model_dump(by_alias=True, mode="json"),
            "txn": txn.model_dump(by_alias=True, mode="json"),
        }
        if external:
            body["external"] = True
        resp = self._send("POST", "/api/schedule", json=body)
        return str(resp.json()["id"])

    def cancel_schedule(self, id: str) -> bool:
        """``POST /api/schedule/{id}/cancel`` → ``True`` when a pending job
        was cancelled; ``False`` for a missing or already-terminal id (a
        no-op, not an error)."""
        return self._manage_schedule(id, "cancel")

    def pause_schedule(self, id: str) -> bool:
        """``POST /api/schedule/{id}/pause`` → ``True`` when a pending job
        was paused; ``False`` when the id was unknown (a no-op)."""
        return self._manage_schedule(id, "pause")

    def resume_schedule(self, id: str) -> bool:
        """``POST /api/schedule/{id}/resume`` → ``True`` when a paused job
        was resumed; ``False`` when the id was unknown (a no-op)."""
        return self._manage_schedule(id, "resume")

    def _manage_schedule(self, id: str, op: str) -> bool:
        """Shared authorize-then-op for cancel/pause/resume (``{db}`` body →
        the response's ``ok``: ``False`` = unknown/terminal id, a no-op —
        real errors surface as non-200 envelopes via ``_send``)."""
        resp = self._send("POST", f"/api/schedule/{id}/{op}", json={"db": self._db})
        return bool(resp.json()["ok"])

    def list_schedules(self) -> list[ScheduleInfo]:
        """``POST /api/schedules`` → every schedule for this db."""
        resp = self._send("POST", "/api/schedules", json={"db": self._db})
        return _SCHEDULES_ADAPTER.validate_python(resp.json()["schedules"])

    # --- data plane: external claims (2026-09-09) ----------------------------

    def claim_schedules(
        self,
        *,
        limit: int | None = None,
        lease_ms: int | None = None,
    ) -> list[ClaimedSchedule]:
        """``POST /api/schedule/claim`` → the claimed jobs with their fencing
        tokens.

        Atomically claims due external jobs (due ``pending`` rows, or
        ``running`` rows whose lease expired), flipping each to ``running`` and
        assigning a monotonic per-job ``leaseGeneration``. Each job's
        :attr:`ClaimedSchedule.lease_generation` is the fencing token the
        worker passes to :meth:`complete_schedule` / :meth:`retry_schedule` /
        :meth:`fail_schedule`; a stale token (the job was re-claimed after lease
        expiry) is rejected ``CONFLICT``.

        Args:
            limit: Max jobs to claim (default 8, capped at 64 server-side).
            lease_ms: Lease length in ms (default 300_000; bounded
                1_000..86_400_000 server-side).
        """
        body: dict[str, Any] = {"db": self._db}
        if limit is not None:
            body["limit"] = limit
        if lease_ms is not None:
            body["leaseMs"] = lease_ms
        resp = self._send("POST", "/api/schedule/claim", json=body)
        return _CLAIMED_ADAPTER.validate_python(resp.json()["jobs"])

    def complete_schedule(self, id: str, lease: int) -> bool:
        """``POST /api/schedule/{id}/complete`` → ``True`` on success. A
        one-shot job is deleted (same terminal as internal success); cron/
        interval jobs advance to their next due instant. ``CONFLICT`` when
        ``lease`` is stale or the job is not running/external.

        Args:
            id: The claimed job's id.
            lease: The ``leaseGeneration`` fencing token from the claim.
        """
        resp = self._send(
            "POST", f"/api/schedule/{id}/complete", json={"db": self._db, "lease": lease}
        )
        return bool(resp.json()["ok"])

    def retry_schedule(
        self, id: str, lease: int, *, delay_ms: int | None = None, error: str | None = None
    ) -> bool:
        """``POST /api/schedule/{id}/retry`` → ``True`` on success. Re-arms the
        job at ``now + delayMs`` (default 60_000 server-side) and records
        ``error`` (when given) as its ``lastError``. ``CONFLICT`` when ``lease``
        is stale.

        Args:
            id: The claimed job's id.
            lease: The ``leaseGeneration`` fencing token from the claim.
            delay_ms: Re-arm delay in ms (default 60_000, capped server-side).
            error: Optional note recorded as the job's ``lastError``.
        """
        body: dict[str, Any] = {"db": self._db, "lease": lease}
        if delay_ms is not None:
            body["delayMs"] = delay_ms
        if error is not None:
            body["error"] = error
        resp = self._send("POST", f"/api/schedule/{id}/retry", json=body)
        return bool(resp.json()["ok"])

    def fail_schedule(self, id: str, lease: int, error: str) -> bool:
        """``POST /api/schedule/{id}/fail`` → ``True`` on success. Moves the job
        to the terminal ``error`` status with ``lastError`` set (reviving an
        errored external job is future scope). ``CONFLICT`` when ``lease`` is
        stale.

        Args:
            id: The claimed job's id.
            lease: The ``leaseGeneration`` fencing token from the claim.
            error: Why the job failed (required — recorded as ``lastError``).
        """
        resp = self._send(
            "POST",
            f"/api/schedule/{id}/fail",
            json={"db": self._db, "lease": lease, "error": error},
        )
        return bool(resp.json()["ok"])

    # --- data plane: bulk ops (POST /api/bulk/delete, GET /api/bulk/{id}) — ARC-005 ---

    def bulk_delete(self, db: str, table: str, filter: FilterExpr) -> BulkOpAccepted:
        """``POST /api/bulk/delete`` ``{db, table, filter}`` → :class:`BulkOpAccepted`.

        Freezes the filter's matching ids and deletes them chunk-by-chunk in
        the background, replying immediately with the op id and match count.
        An over-cap match count is rejected ``BAD_REQUEST`` ("narrow the
        filter") — an unfiltered whole-table delete goes through the admin
        purge route instead. Poll with :meth:`bulk_status`.
        """
        return self._admin_executor.run(_op_bulk_delete(db, table, filter))

    def bulk_status(self, db: str, id: str) -> BulkOpInfo:
        """``GET /api/bulk/{id}?db=<db>`` → :class:`BulkOpInfo`.

        ``state`` is ``running``/``complete``/``failed``; ``error`` is present
        only on ``failed``. An unknown id (or one lost to a restart) is
        ``NOT_FOUND``.
        """
        return self._admin_executor.run(_op_bulk_status(db, id))

    # --- data plane: workflows (POST /api/workflows*) — FM-29 ---

    def start_workflow(self, spec: WorkflowSpec) -> str:
        """``POST /api/workflows`` → the new run's id."""
        body = {"db": self._db, "spec": spec.model_dump(by_alias=True, mode="json")}
        resp = self._send("POST", "/api/workflows", json=body)
        return str(resp.json()["id"])

    def list_workflows(self, status: WorkflowStatus | None = None) -> list[WorkflowInfo]:
        """``POST /api/workflows/list`` → this db's runs, newest first (an
        optional ``status`` filter; capped at 100 server-side)."""
        body: dict[str, Any] = {"db": self._db}
        if status is not None:
            body["status"] = status
        resp = self._send("POST", "/api/workflows/list", json=body)
        return _WORKFLOWS_ADAPTER.validate_python(resp.json()["workflows"])

    def cancel_workflow(self, id: str) -> bool:
        """``POST /api/workflows/{id}/cancel`` → ``True`` when a pending/running
        run flipped to cancelled; ``False`` for a missing or already-terminal
        run (a no-op, not an error)."""
        resp = self._send("POST", f"/api/workflows/{id}/cancel", json={"db": self._db})
        return bool(resp.json()["cancelled"])

    def signal_workflow(self, id: str, name: str, payload: Any | None = None) -> bool:
        """``POST /api/workflows/{id}/signal`` → deliver a named signal to a run
        parked at an ``awaitSignal`` step. ``True`` when delivered (the payload
        lands in the step outcome's ``signal``; the run wakes on its next
        advance). ``NOT_FOUND`` for an unknown run; ``CONFLICT`` when the run is
        not waiting or is waiting on a different name."""
        body: dict[str, Any] = {"db": self._db, "name": name}
        if payload is not None:
            body["payload"] = payload
        resp = self._send("POST", f"/api/workflows/{id}/signal", json=body)
        return bool(resp.json()["delivered"])

    # --- data plane: batch query (POST /api/query-batch) ---

    def batch_query(self, queries: list[Query | TableQuery]) -> list[BatchQueryOutcome]:
        """Fan out over many queries in one round trip → one outcome per input.

        ``POST /api/query-batch`` runs auth/owner resolution once for the whole
        request; each query's outcome lands in its own aligned slot. Each
        ``BatchQueryOutcome.result`` is the raw untagged ``QueryResult``; decode
        with ``query.parse_result(model, terminal, outcome.result)`` per query.

        Args:
            queries: The built (or buildable) queries, in the desired order.

        Returns:
            One ``BatchQueryOutcome`` per input, length-aligned with it. An
            errored query becomes that slot's ``{ok: false, error}`` and never
            fails the batch.

        Raises:
            RtDbError: Only a db-level bearer/authorize failure (non-200).
        """
        wire_queries = [
            (q.build() if isinstance(q, TableQuery) else q).model_dump(by_alias=True, mode="json")
            for q in queries
        ]
        resp = self._send(
            "POST", "/api/query-batch", json={"db": self._db, "queries": wire_queries}
        )
        return _BATCH_ADAPTER.validate_python(resp.json()["results"])

    def mutate_batch(
        self, txns: list[Transaction], *, idempotency_keys: list[str | None] | None = None
    ) -> list[BatchMutateOutcome]:
        """``POST /api/mutate-batch`` with one aligned outcome per transaction."""
        if idempotency_keys is not None and len(idempotency_keys) != len(txns):
            raise ValueError("idempotency_keys must match txns length")
        entries = []
        for i, txn in enumerate(txns):
            entry: dict[str, Any] = {"txn": txn.model_dump(by_alias=True, mode="json")}
            if idempotency_keys is not None and idempotency_keys[i] is not None:
                entry["idempotencyKey"] = idempotency_keys[i]
            entries.append(entry)
        resp = self._send("POST", "/api/mutate-batch", json={"db": self._db, "txns": entries})
        return [BatchMutateOutcome.model_validate(v) for v in resp.json()["results"]]

    # --- data plane: change feed (GET /api/db/{db}/changes) ---

    def changes(
        self,
        since: int | None = None,
        *,
        table: str | None = None,
        limit: int | None = None,
    ) -> ChangeFeedResponse:
        """``GET /api/db/{db}/changes?since=&table=&limit=`` → one page of
        committed document ops with ``seq > since``, oldest first. ``None``
        (the default) sends no ``since`` and starts at the oldest op the server
        retains, which never expires. An explicit ``0`` is a position and
        expires once the log has been trimmed.

        Machine-token only (a user session gets ``FORBIDDEN``). Advance
        ``since`` to ``next_seq`` after processing a page and loop while
        ``next_seq < head``. ``table`` filters to one table (the cursor stays
        global); ``limit`` defaults to 500 server-side, clamped to 1000.

        Raises:
            RtDbError: ``CURSOR_EXPIRED`` (410) when ``since`` predates the
                retained log or is ahead of ``head``. To resync, request a page with no
                ``since`` and keep its ``head`` and ``log_id``, re-read the mirrored
                data, then resume with ``since=head``.
        """
        params: dict[str, Any] = {}
        if since is not None:
            params["since"] = since
        if table is not None:
            params["table"] = table
        if limit is not None:
            params["limit"] = limit
        resp = self._send("GET", f"/api/db/{self._db}/changes", params=params)
        return ChangeFeedResponse.model_validate(resp.json())

    # --- auth token validation (GET /auth/me, GET /auth/validate) ---

    def auth_me(self) -> AuthedUser:
        """``GET /auth/me`` → the principal this client's bearer resolves to.

        Session-only validation: machine tokens are rejected by the server
        (401) and surface as the standard :class:`RtDbError` envelope. To
        validate an arbitrary token (a trusted backend checking a player's
        credential), use :meth:`auth_validate`.
        """
        resp = self._send("GET", "/auth/me")
        return AuthedUser.model_validate(resp.json()["user"])

    def auth_validate(self, token: str) -> AuthedUser:
        """``GET /auth/validate`` with ``token`` as the bearer → the principal
        it resolves to.

        Unlike :meth:`auth_me` (which validates this client's own credential),
        this takes the token to validate as an argument and accepts both
        session and machine tokens — for a trusted backend validating a
        player's token. An invalid/expired token surfaces as the standard
        :class:`RtDbError` auth envelope.
        """
        resp = self._send("GET", "/auth/validate", headers={"Authorization": f"Bearer {token}"})
        return AuthedUser.model_validate(resp.json()["user"])

    def enroll(self, grant: str) -> EnrollResult:
        """``POST /auth/enroll`` ``{grant}`` → :class:`EnrollResult`.

        Redeems a one-time enrollment grant (host-machine-auth): the ONLY body
        field is ``grant`` — the server's strict DTO rejects any db/host/capability
        override, so the returned ``db``/``capability`` are exactly what the
        admin fixed at grant creation. The route is public and unauthenticated;
        invalid/expired/revoked/used grants surface as the generic 401
        :class:`RtDbError` envelope.
        """
        resp = self._send("POST", "/auth/enroll", json={"grant": grant})
        return EnrollResult.model_validate(resp.json())

    # --- storage (machine token; HTTP-only, bypasses the committer) ---

    def upload(
        self,
        data: bytes | IO[bytes] | Iterable[bytes],
        *,
        content_type: str | None = None,
    ) -> UploadResult:
        """``POST /api/storage/{db}`` with a raw body → server-computed metadata.

        Unlike every other method the body is NOT JSON. httpx handles all three
        ``data`` forms natively when passed via ``content=``, so large files are
        uploaded without being fully buffered in memory (ENH-021).

        Args:
            data: ``bytes`` (buffered), a binary file-like object (anything
                with ``.read()`` — streamed in 64 KiB chunks), or an iterable
                of bytes chunks (streamed, chunked transfer-encoding).
            content_type: Sets the ``Content-Type`` header AND is stored as
                the file's type; when ``None`` the header is left unset (httpx
                defaults to ``application/octet-stream``).

        Returns:
            The server-computed ``UploadResult`` (id, sha256, size, type).

        Raises:
            RtDbError: Non-2xx, or ``data`` is not one of the three forms.
        """
        if isinstance(data, (str, Mapping)) or not isinstance(data, (bytes, Iterable)):
            raise RtDbError(
                ErrorCode.BAD_REQUEST,
                "upload data must be bytes, a file-like object, or an iterable of bytes",
            )
        headers = {"Content-Type": content_type} if content_type is not None else None
        resp = self._send(
            "POST",
            f"/api/storage/{self._db}",
            content=data,
            headers=headers,
        )
        return UploadResult.model_validate(resp.json())

    def delete_file(self, id: str) -> None:
        """``DELETE /api/storage/{db}/{id}``. Raises ``RtDbError`` on non-2xx."""
        resp = self._send("DELETE", f"/api/storage/{self._db}/{id}")
        if not resp.json().get("ok"):
            raise RtDbError(ErrorCode.INTERNAL, "delete file returned ok=false")

    def get_file_metadata(self, id: str) -> FileMetadata:
        """``GET /api/storage/{db}/{id}/metadata`` → stored file metadata."""
        resp = self._send("GET", f"/api/storage/{self._db}/{id}/metadata")
        return FileMetadata.model_validate(resp.json())

    def list_files(self, limit: int | None = None, offset: int | None = None) -> list[FileMetadata]:
        """``GET /api/storage/{db}[?limit=&offset=]`` → the db's stored files,
        newest-first. The server defaults to 1000 files and caps ``limit`` at 1000."""
        params: dict[str, Any] = {}
        if limit is not None:
            params["limit"] = limit
        if offset is not None:
            params["offset"] = offset
        resp = self._send("GET", f"/api/storage/{self._db}", params=params or None)
        return [FileMetadata.model_validate(f) for f in resp.json()["files"]]

    def get_signed_url(self, id: str, *, ttl_seconds: int | None = None) -> SignedUrl:
        """``GET /api/storage/{db}/{id}/signed-url`` → ``SignedUrl``.

        ``ttl_seconds`` is optional (server default 1h, capped at 7d); when
        ``None`` the request omits the query parameter.
        """
        params = {"ttlSeconds": ttl_seconds} if ttl_seconds is not None else None
        resp = self._send("GET", f"/api/storage/{self._db}/{id}/signed-url", params=params)
        return SignedUrl.model_validate(resp.json())

    def fetch_schema(self) -> SchemaDef:
        """Fetch the pushed schema using the machine credential."""
        resp = self._send("GET", f"/api/db/{quote(self._db, safe='')}/schema")
        return SchemaDef.model_validate(resp.json())

    def mint_share_grant(
        self, table: str, id: str, *, blob_id: str | None = None, ttl_seconds: int | None = None
    ) -> ShareGrant:
        """Issue a time-limited grant for one document and optional blob."""
        resp = self._send(
            "POST",
            f"/api/db/{quote(self._db, safe='')}/share-grants",
            json=grant_body(table, id, blob_id, ttl_seconds),
        )
        return ShareGrant.model_validate(resp.json())

    def revoke_share_grant(self, token: str) -> None:
        """Revoke the specified document grant."""
        self._send(
            "DELETE", f"/api/db/{quote(self._db, safe='')}/share-grants/{grant_segment(token)}"
        )

    def read_share(self, token: str) -> dict[str, Any]:
        """Read the shared row without forwarding the machine credential."""
        return dict((self._public_share(token, "")).json())

    def get_share_signed_url(self, token: str, *, ttl_seconds: int | None = None) -> SignedUrl:
        """Fetch a signed URL for the granted blob."""
        params = {"ttlSeconds": ttl_seconds} if ttl_seconds is not None else None
        resp = self._public_share(token, "/signed-url", params)
        return SignedUrl.model_validate(resp.json())

    def _public_share(
        self, token: str, suffix: str, params: dict[str, int] | None = None
    ) -> httpx.Response:
        req = self._client.build_request(
            "GET", f"/share/{grant_segment(token)}{suffix}", params=params
        )
        req.headers.pop("Authorization", None)
        req.headers.pop("Cookie", None)
        resp = self._client.send(req)
        if not resp.is_success:
            raise RtDbError.from_http(resp.status_code, resp.content)
        _require_json_object(resp, "/share/{token}")
        return resp

    def get_url(self, id: str) -> str:
        """The public serve URL (``GET /storage/{id}``) — no request is made."""
        return f"{self._base}/storage/{id}"

    # --- admin control plane (admin key as the token) ---
    #
    # Façades over the shared admin request layer (ARC-108). Each method builds
    # an ``_AdminRequest`` via an ``_op_*`` builder and delegates to the
    # ``_SyncAdminExecutor``. The canonical full-surface client is
    # :class:`par_rt_db.admin.RtDbAdminClient`; see the ``_op_*`` builders there
    # for the authoritative request-construction and response-parsing logic.

    def create_db(self, name: str) -> str:
        """``POST /admin/create-db`` ``{name}`` → creation identity."""
        return self._admin_executor.run(_op_create_db(name))

    def delete_db(self, name: str, confirm: str, expected_creation_id: str | None = None) -> None:
        """``POST /admin/delete-db`` ``{name, confirm[, expectedCreationId]}`` → ``{ok:true}``.

        The server rejects with ``BAD_REQUEST`` unless ``confirm == name``
        exactly — the typed confirmation guard against accidental deletion.
        A mismatched ``expected_creation_id`` fails with ``CONFLICT``, deleting nothing.
        """
        self._admin_executor.run(_op_delete_db(name, confirm, expected_creation_id))

    def push_schema(self, db: str, schema: SchemaDef) -> None:
        """``POST /admin/push-schema`` ``{db, schema}`` → ``{ok:true}``."""
        self._admin_executor.run(_op_push_schema(db, schema))

    def list_dbs(self) -> list[str]:
        """``GET /admin/dbs`` → ``{databases:[...]}``."""
        return self._admin_executor.run(_op_list_dbs())

    def mint_token(
        self,
        db: str,
        name: str,
        *,
        expires_at: int | None = None,
        read_only: bool = False,
        tables: list[str] | None = None,
        owner: str | None = None,
        insert_values: dict[str, InsertRule] | None = None,
    ) -> MintedToken:
        """``POST /admin/mint-token`` with capability fields → ``{tokenId, token}``.

        See :meth:`par_rt_db.admin.RtDbAdminClient.mint_token` for body semantics.
        """
        return self._admin_executor.run(
            _op_mint_token(
                db,
                name,
                expires_at=expires_at,
                read_only=read_only,
                tables=tables,
                owner=owner,
                insert_values=insert_values,
            )
        )

    def revoke_token(self, token_id: str) -> None:
        """``POST /admin/revoke-token`` ``{tokenId}`` → ``{ok:true}``."""
        self._admin_executor.run(_op_revoke_token(token_id))

    def update_token(
        self,
        token_id: str,
        tables: list[str] | None | object = _UNSET,
        *,
        owner: str | None | object = _UNSET,
        insert_values: dict[str, InsertRule] | None | object = _UNSET,
    ) -> TokenInfo:
        """``PATCH /admin/token/{token_id}`` ``{tables}`` → ``TokenInfo``.

        See :meth:`par_rt_db.admin.RtDbAdminClient.update_token` for semantics.
        """
        return self._admin_executor.run(
            _op_update_token(token_id, tables, owner=owner, insert_values=insert_values)
        )

    def export_db(self, db: str) -> str:
        """``GET /admin/export-db?db=<db>`` → the database snapshot as JSONL text."""
        return self._admin_executor.run(_op_export_db(db))

    def import_db(self, db: str, jsonl: str) -> None:
        """``POST /admin/import-db?db=<db>`` with an ``application/x-ndjson`` body."""
        self._admin_executor.run(_op_import_db(db, jsonl))

    @contextmanager
    def export_db_stream(self, db: str) -> Generator[Iterator[bytes]]:
        """Streaming companion to :meth:`export_db`: a context manager yielding
        the snapshot JSONL as an iterator of byte chunks (transport-decompressed)
        without buffering the whole export. Same bytes as :meth:`export_db`.
        """
        with self._admin_executor.stream(_op_export_db(db)) as chunks:
            yield chunks

    def import_db_stream(self, db: str, chunks: Iterable[bytes]) -> None:
        """Streaming companion to :meth:`import_db`: uploads JSONL byte chunks as
        they are produced (chunked request body) so client memory stays bounded.
        """
        self._admin_executor.run(_op_import_db_stream(db, chunks))

    def allowlist_add(self, db: str, email: str) -> None:
        """``POST /admin/allowlist`` ``{db, action:"add", email}`` → ``{ok:true}``."""
        self._admin_executor.run(_op_allowlist_add(db, email))

    def allowlist_remove(self, db: str, email: str) -> None:
        """``POST /admin/allowlist`` ``{db, action:"remove", email}`` → ``{ok:true}``."""
        self._admin_executor.run(_op_allowlist_remove(db, email))

    def allowlist_list(self, db: str) -> list[str]:
        """``GET /admin/allowlist?db=<db>`` → ``{emails:[...]}``."""
        return self._admin_executor.run(_op_allowlist_list(db))

    def admins_list(self) -> list[AdminMember]:
        """``GET /admin/admins`` → ``{admins:[{email, githubId?}]}``."""
        return self._admin_executor.run(_op_admins_list())

    def admins_add(self, email: str, github_id: int | None = None) -> None:
        """``POST /admin/admins`` ``{email, githubId?}`` → ``{ok:true}``.

        ``githubId`` is omitted from the body when ``None`` (matches the
        server's ``skip_serializing_if`` rule).
        """
        self._admin_executor.run(_op_admins_add(email, github_id))

    def admins_remove(self, email: str) -> None:
        """``DELETE /admin/admins`` ``{email}`` → ``{ok:true}``.

        Body-on-DELETE (axum reads it from the request body, not the URL) —
        mirrors the rust-client's ``delete_json``.
        """
        self._admin_executor.run(_op_admins_remove(email))

    def list_tokens(self, db: str) -> list[TokenInfo]:
        """``GET /admin/tokens?db=<db>`` → ``{tokens:[{id,name,createdAt,revoked}]}``."""
        return self._admin_executor.run(_op_list_tokens(db))

    def get_schema(self, db: str) -> SchemaDef:
        """``GET /admin/dbs/{db}/schema`` → the database's pushed ``SchemaDef``."""
        return self._admin_executor.run(_op_get_schema(db))

    def get_json_schema(self, db: str) -> dict[str, Any]:
        """``GET /admin/db/{db}/schema/json-schema`` → JSON Schema (draft 2020-12) export."""
        return self._admin_executor.run(_op_get_json_schema(db))

    def db_stats(self, db: str) -> DbStats:
        """``GET /admin/dbs/{db}/stats`` → per-table row counts + storage sizes."""
        return self._admin_executor.run(_op_db_stats(db))

    def metrics(self) -> MetricsSnapshot:
        """``GET /admin/metrics`` → server-wide counters and gauges."""
        return self._admin_executor.run(_op_metrics())

    def presence_rooms(self) -> PresenceRoomsResponse:
        """``GET /admin/presence`` → per-replica live room inspector."""
        return self._admin_executor.run(_op_presence_rooms())

    def get_config(self) -> ConfigResponse:
        """``GET /admin/config`` → redacted running config + build identity + admins."""
        return self._admin_executor.run(_op_get_config())

    def patch_config(self, patch: HotConfigPatch | Mapping[str, Any]) -> ConfigResponse:
        """``PATCH /admin/config`` with a partial hot-config body → updated config.

        See :meth:`par_rt_db.admin.RtDbAdminClient.patch_config` for body semantics.
        """
        return self._admin_executor.run(_op_patch_config(patch))

    def ops_recent(
        self,
        *,
        db: str | None = None,
        table: str | None = None,
        n: int | None = None,
    ) -> list[OpEvent]:
        """``GET /admin/ops/recent`` → recent document-op events, newest-first.

        All filter opts are optional; omitted filters are not sent. ``n`` caps
        the result count (server-side max 500).
        """
        return self._admin_executor.run(_op_ops_recent(db=db, table=table, n=n))

    # --- admin data access: owner-bypass query/mutate (admin key) ---

    def admin_query(self, db: str, query: Query | TableQuery, *, model: type = dict) -> Any:
        """``POST /admin/db/{db}/query`` ``{query}`` → parsed ``{result}``.

        See :meth:`par_rt_db.admin.RtDbAdminClient.admin_query` for owner-bypass semantics.
        """
        return self._admin_executor.run(_op_admin_query(db, query, model=model))

    def admin_mutate(
        self,
        db: str,
        txn: Transaction,
        *,
        idempotency_key: str | None = None,
    ) -> list[StepResult]:
        """``POST /admin/db/{db}/mutate`` ``{txn, idempotencyKey?}`` → ``{results}``.

        See :meth:`par_rt_db.admin.RtDbAdminClient.admin_mutate` for owner-bypass semantics.
        """
        return self._admin_executor.run(_op_admin_mutate(db, txn, idempotency_key=idempotency_key))

    def migrate_schema(
        self,
        db: str,
        directives: list[Directive] | MigrateRequest,
        *,
        dry_run: bool = False,
    ) -> MigrateResult:
        """``POST /admin/db/{db}/migrate`` ``{directives, dryRun}`` → ``MigrateResult``.

        See :meth:`par_rt_db.admin.RtDbAdminClient.migrate_schema` for body semantics.
        """
        return self._admin_executor.run(_op_migrate_schema(db, directives, dry_run=dry_run))

    # --- admin control plane: managed backups (admin key) ---

    def backup_now(self) -> None:
        """``POST /admin/backup`` → 202; one ``pg_dump`` runs in the background.

        Idempotent trigger guard: a second call while one is running → 409
        ``CONFLICT``. The dump runs outside the committer (``pg_dump`` is a
        read), so no document tables or subscriptions are touched.
        """
        self._admin_executor.run(_op_backup_now())

    def list_backups(self) -> dict[str, Any]:
        """``GET /admin/backups`` → ``{running: bool, backups: [{name, sizeBytes, createdMs}]}``.

        Newest-first. A missing backup dir returns an empty list rather than
        erroring — the endpoint describes what is on disk. ``running`` is the
        in-progress flag for the manual ``POST /admin/backup`` trigger.
        """
        return self._admin_executor.run(_op_list_backups())

    def download_backup(self, name: str) -> bytes:
        """``GET /admin/backups/{name}`` → the dump file's raw bytes.

        The response body is ``application/octet-stream``; do not JSON-decode.
        The server validates ``name`` (``rtdb-<stamp>.dump`` shape) before any
        filesystem access, so a traversal-shaped name is rejected at the edge.
        """
        return self._admin_executor.run(_op_download_backup(name))

    def delete_backup(self, name: str) -> None:
        """``DELETE /admin/backups/{name}`` → 204; removes one dump file.

        Same ``validate_dump_name`` short-circuit as download; 404 if the file
        is already gone.
        """
        self._admin_executor.run(_op_delete_backup(name))

    def restore_backup(self, name: str) -> dict[str, Any]:
        """``POST /admin/restore`` ``{name, confirm}`` → ``{target, instructions}``.

        ``confirm`` is sent equal to ``name`` (typed guard, mirroring
        ``delete_db``). The live DB is never touched: restore creates a fresh
        ``rtdb_restored_<stamp>`` DB and ``pg_restore``s into it. The response
        carries the target DB name and cutover instructions.
        """
        return self._admin_executor.run(_op_restore_backup(name))

    # --- request plumbing ---

    def _send(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        """Issue a request; raise ``RtDbError`` on non-2xx, else return response.

        The bearer header is set on the underlying ``httpx.Client`` (constructor
        time), so callers pass only the method, path, and per-request kwargs
        (``json``/``content``/``headers``/``params``).
        """
        resp = self._client.request(method, path, **kwargs)
        if not resp.is_success:
            raise RtDbError.from_http(resp.status_code, resp.content)
        # Every data-plane route answers with a JSON object body; an
        # unparseable one must surface as RtDbError naming the route
        # (ts/rust/swift parity), not a raw JSONDecodeError at the caller's
        # resp.json()[...] subscript.
        _require_json_object(resp, path)
        return resp
