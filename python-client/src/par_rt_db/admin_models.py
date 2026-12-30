"""Shared HTTP/admin response models for par-rt-db (ARC-108).

The canonical home of the camelCase-on-the-wire / snake_case-in-Python response
models used by every admin-bearing client (sync/async × data-plane/admin).
Formerly defined in :mod:`par_rt_db.http_client`, these were moved out so the
canonical admin module (:mod:`par_rt_db.admin`) no longer depends on the module
it supersedes (ARC-108 collapsed the four duplicated admin model definitions into
this one home).

:mod:`par_rt_db.http_client` and :mod:`par_rt_db.aio_http_client` re-import
these names so every existing ``from par_rt_db.http_client import X`` continues
to resolve to the same class object (the model-identity regression at
``test_http_client.py::test_top_level_minted_token_is_http_client_minted_token``
locks this down). There is exactly one model type per response shape across the
sync/async data-plane and admin clients.

The storage models (``UploadResult`` / ``FileMetadata`` / ``SignedUrl``) were
formerly defined in :mod:`par_rt_db.http_client` and are now defined here too
(the admin file-storage surface — ENH/A3 — needs ``FileMetadata`` in the admin
builders, and :mod:`par_rt_db.admin` cannot import from the module it
supersedes); :mod:`par_rt_db.http_client` re-exports them so every existing
``from par_rt_db.http_client import FileMetadata`` resolves to the same class
object.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, model_serializer
from pydantic_core.core_schema import SerializerFunctionWrapHandler

from .mutation import StepResult
from .schema import SchemaDef
from .wire import to_camel


class _Wire(BaseModel):
    """camelCase wire keys, reject unknown fields — for HTTP response models."""

    model_config = ConfigDict(
        extra="forbid",
        populate_by_name=True,
        alias_generator=to_camel,
    )


class MintedToken(_Wire):
    """``POST /admin/mint-token`` response: ``{tokenId, token}``."""

    token_id: str
    token: str


class HostCapability(_Wire):
    """A versioned, host-scoped capability carried on a machine token —
    serialized with a camelCase ``"type"`` tag, e.g.
    ``{"type":"parMeshV1","host":"macdaddy"}`` (the shared vocabulary of
    ``core/src/host_capability.rs``).

    Strict on parse, mirroring the server's hand-written serde
    ``Deserialize``: an unknown tag, an unknown property, a missing ``host``,
    or a malformed ``host`` is rejected rather than silently dropped — the
    client never normalizes a host name. The ``type`` tag is required, exactly
    as the server requires it on the wire.
    """

    type: Literal["parMeshV1"]
    host: str = Field(pattern=r"^[a-z0-9][a-z0-9-_]{0,31}$")


class EnrollmentGrant(_Wire):
    """``POST /admin/enrollment-grants`` response. ``grant`` is the one-time
    plaintext secret — shown exactly once, never stored in plaintext
    server-side (only its sha256 digest is persisted). ``expiresAt`` is
    epoch-millis and at most 15 minutes out."""

    grant_id: str
    grant: str
    db: str
    capability: HostCapability
    expires_at: int


class EnrollResult(_Wire):
    """``POST /auth/enroll`` response — the machine credential minted by
    redeeming an enrollment grant, plus the grant's fixed scope (``db`` and
    ``capability`` are whatever the admin fixed at grant creation; the
    request carries only the grant secret)."""

    token_id: str
    token: str
    db: str
    capability: HostCapability


class AdminMember(_Wire):
    """``GET /admin/admins`` row — ``{email, githubId?}``."""

    email: str
    github_id: int | None = None


class InsertRule(_Wire):
    """One table's insert rule on a machine token: the token may only insert
    documents whose ``field`` holds one of ``values``, and may make no other
    document write on that table."""

    field: str
    values: list[str]


class TokenInfo(_Wire):
    """``GET /admin/tokens`` row — ``{id, name, createdAt, revoked, expiresAt,
    readOnly, tables, schemaRead, hostCapability?, owner}``.

    The optional fields default so an older server that omits them still
    deserializes (matches the server's ``#[serde(default)]`` on
    ``TokenRow``); a current server always sends them. ``expiresAt``/``tables``
    are ``None`` for a full-access token; ``readOnly`` is ``False`` for a
    read-write token. ``hostCapability`` mirrors the server's
    ``skip_serializing_if``: ABSENT (never ``null``) on rows minted without a
    capability, so it defaults to ``None`` and a legacy caller dumping the
    row with ``exclude_none`` never sees the new key.

    ``owner`` is the token's owner scope. A current server always sends it,
    ``null`` marking a non-scoped token. ``insertValues`` is the token's insert
    rules by table name, absent when there are none.
    """

    id: str
    name: str
    created_at: int
    revoked: bool
    expires_at: int | None = None
    read_only: bool = False
    tables: list[str] | None = None
    schema_read: bool = False
    host_capability: HostCapability | None = None
    owner: str | None = None
    insert_values: dict[str, InsertRule] | None = None


class SessionInfo(_Wire):
    """One active interactive session row from ``GET /admin/sessions``.

    ``tokenHash`` is a non-reversible sha256 digest (the plaintext token is
    never stored), safe to surface to an admin and used to target a row for
    revoke. ``email``/``name``/``login`` are ``None`` when the user has none
    (e.g. an anonymous session); ``name`` is the OAuth provider's display name
    and, unlike ``login``, is never a handle or an email fallback. Mirrors the
    ts-client ``SessionInfo`` byte-for-byte (camelCase on the wire).
    """

    token_hash: str
    user_id: str
    email: str | None = None
    name: str | None = None
    login: str | None = None
    anonymous: bool = False
    created_at: int
    expires_at: int


class MergeConflict(_Wire):
    """One row of :class:`MergeDbResult.conflicts` — a document skipped
    because re-stamping it would violate a unique index. Mirrors
    ``server::merge::MergeConflict``."""

    table: str
    id: str


class MergeDbResult(_Wire):
    """Per-db outcome of the anon→real merge — restamped-doc counts per table
    plus the rows skipped over a unique-index conflict. Mirrors
    ``server::merge::MergeDbResult``."""

    tables: dict[str, int]
    conflicts: list[MergeConflict]


class MergeReport(_Wire):
    """``POST /admin/merge-users`` response — the full-instance merge outcome:
    per-db re-stamp results, storage blob owner swaps, session re-points, and
    the guarded anon-row delete. Mirrors ``server::merge::MergeReport``."""

    dbs: dict[str, MergeDbResult]
    storage_repointed: int
    sessions_repointed: int
    anon_deleted: bool


class TableStat(_Wire):
    """One row of ``DbStats.tables`` — ``{name, rowCount, sizeBytes}``."""

    name: str
    row_count: int
    size_bytes: int


class DbStats(_Wire):
    """``GET /admin/dbs/{db}/stats`` response — per-table row counts + sizes
    plus the ENH-011 per-db quota/usage triple (``0`` = unlimited). The server
    always emits the eight quota/usage fields plus ``creation_id``;
    ``extra='forbid'`` means a response missing any would be rejected, matching
    the server's non-optional ``DbStatsResponse``
    (``creation_id`` alone is defaulted for older servers).
    """

    tables: list[TableStat]
    total_size_bytes: int
    tables_quota: int
    tables_used: int
    storage_quota_bytes: int
    storage_used_bytes: int
    subs_quota: int
    subs_used: int
    # Defaulted so a client built against this server still decodes an older
    # server's response, which lacks the field.
    creation_id: str = ""


class LatencyStats(_Wire):
    """p50/p95/p99 latency percentile triple (microseconds). Field names are
    already lowercase, so ``to_camel`` leaves them as ``p50``/``p95``/``p99``."""

    p50: int
    p95: int
    p99: int


class DbSubCounters(_Wire):
    """Per-db subscription counter row — the shape shared by ``perDb[]`` on
    ``GET /admin/subscriptions`` and ``perDbSubs[]`` on ``GET /admin/metrics``.
    Mirrors ``server::subs::DbSubCounters``."""

    db: str
    reruns: int
    skips_point: int
    skips_indexed: int
    skips_ordered: int
    missed: int
    # ENH-024: ``skips`` totals the three classes and ``rerun_ratio`` is
    # ``reruns / max(1, reruns + skips)`` in [0, 1] (sustained > 0.5 means
    # re-runs dominate this db's fan-out). Defaulted so a client built against
    # a newer server still deserializes an older server's response.
    skips: int = 0
    rerun_ratio: float = 0.0


class DbQuotaCounters(_Wire):
    """One db's quota-rejection counters (``perDbQuota[]`` on ``GET /admin/metrics``)."""

    db: str
    tables: int
    storage: int
    subs: int


class DbWorkflowStatusCounts(_Wire):
    """One db's workflow-run counts by status (``perDbWorkflows[]`` on ``GET /admin/metrics``)."""

    db: str
    pending: int
    running: int
    waiting: int
    success: int
    failed: int
    cancelled: int


class PresenceRoomInspect(_Wire):
    """One room's live footprint — the rows of ``GET /admin/presence`` and
    ``presenceDetail`` on ``GET /admin/metrics``. In multi-instance mode
    ``member_count``/``state_bytes`` are merged with gossiped peer
    membership; ``local_member_count`` is always this replica's own count
    and ``merged_with_peers`` says whether the merge happened
    (eventually-consistent, best-effort — never an authoritative total)."""

    room: str
    member_count: int
    local_member_count: int = 0
    state_bytes: int
    oldest_member_age_ms: int
    merged_with_peers: bool = False


class PresenceRoomsResponse(_Wire):
    """``GET /admin/presence`` response — per-replica live room inspector."""

    rooms: list[PresenceRoomInspect] = Field(default_factory=list)


class MetricsSnapshot(_Wire):
    """``GET /admin/metrics`` response — server-wide counters and gauges.

    The ``subs_*`` fields default to 0 so a client built against a newer server
    still deserializes an older server's response (these counters landed
    2026-07-29); 0 is the correct "not reported" value for a monotonic counter.
    ``per_db_subs`` defaults to empty for the same reason (added 2026-08-05 with
    the live subscription inspector, ENH-010).

    Unlike the other admin models this one ignores unknown keys: the server
    gains counters in most releases.
    """

    model_config = ConfigDict(extra="ignore")

    queries_total: int
    mutations_total: int
    uploads_total: int
    ws_connections: int
    active_subscriptions: int
    pool_size: int
    pool_idle: int
    uptime_seconds: int
    query_latency: LatencyStats
    mutate_latency: LatencyStats
    subscribe_latency: LatencyStats
    subs_reruns_total: int = 0
    subs_skips_point_total: int = 0
    subs_skips_indexed_total: int = 0
    subs_skips_ordered_total: int = 0
    subs_skip_verifications_total: int = 0
    subs_missed_pushes_total: int = 0
    ttl_expired_total: int = 0
    scheduled_missed_total: int = 0
    merge_docs_total: int = 0
    image_transforms_hit_total: int = 0
    image_transforms_miss_total: int = 0
    image_transforms_error_total: int = 0
    image_transform_bytes_total: int = 0
    presence_updates_total: int = 0
    presence_broadcasts_total: int = 0
    presence_ttl_expiries_total: int = 0
    per_db_subs: list[DbSubCounters] = Field(default_factory=list)
    # ``presence_*`` counters landed with ENH-015 (2026-08); the quota/workflow
    # fields with ENH-011 / FM-29. All default so a client built against this
    # model still parses an older server's response.
    presence_rooms: int = 0
    presence_sessions: int = 0
    presence_detail: list[PresenceRoomInspect] = Field(default_factory=list)
    quota_rejections_tables_total: int = 0
    quota_rejections_storage_total: int = 0
    quota_rejections_subs_total: int = 0
    admin_auth_failures_total: int = 0
    per_db_quota: list[DbQuotaCounters] = Field(default_factory=list)
    workflow_steps_success_total: int = 0
    workflow_steps_retry_total: int = 0
    workflow_steps_fail_total: int = 0
    per_db_workflows: list[DbWorkflowStatusCounts] = Field(default_factory=list)


class HotConfig(_Wire):
    """Runtime-mutable hot config — mirrors ``server::config::HotConfig``."""

    allowed_origins: list[str]
    session_ttl_days: int
    max_file_size: int
    idempotency_ttl_ms: int
    # Per-db resource quotas (ENH-011); 0 = unlimited. Mirrors server HotConfig.
    max_tables_per_db: int = 0
    max_storage_bytes_per_db: int = 0
    max_subs_per_db: int = 0
    # F7 change feed: newest rows retained per db's change log. Defaults so a
    # client built against this model still parses an older server's response
    # (``extra="forbid"`` would otherwise reject the live one).
    change_log_max_rows: int = 100000
    # HTTP rate-limit ceilings (requests/minute; 0 = unlimited). Defaults so a
    # client built against this model still parses an older server's response.
    per_token_rpm: int = 0
    per_db_rpm: int = 0


class HotSources(_Wire):
    """Per-field provenance for the ``hot`` block of ``GET /admin/config`` —
    mirrors the server's ``HotSourcesView``. Each value is ``"env"`` when the
    running value equals what the environment alone would seed, or
    ``"persisted"`` when the persisted ``rtdb_config`` row diverges from the
    env seed for that field. The server always sends all ten keys; older
    servers omit the object entirely, so
    :attr:`ConfigResponse.hot_sources` defaults to ``None`` there.
    """

    allowed_origins: str
    session_ttl_days: str
    max_file_size: str
    idempotency_ttl_ms: str
    max_tables_per_db: str
    max_storage_bytes_per_db: str
    max_subs_per_db: str
    change_log_max_rows: str
    per_token_rpm: str
    per_db_rpm: str


class StorageSignedUrls(_Wire):
    """Boot-pinned ``RTDB_STORAGE_REQUIRE_SIGNED_URLS`` scope (read-only).

    ``mode`` is ``off``, ``all`` or ``databases``; ``databases`` is empty unless
    ``mode`` is ``databases``."""

    mode: str
    databases: list[str]


class ConfigResponse(_Wire):
    """``GET /admin/config`` response — redacted boot config + hot config (plus
    its per-field ``hotSources`` provenance, absent on older servers) + build
    identity + admin allowlist. Secrets surface as configured-bools, never values."""

    port: int
    public_url: str
    github_base_url: str
    github_api_url: str
    database_url_configured: bool
    admin_key_configured: bool
    github_configured: bool
    google_configured: bool
    gitlab_configured: bool
    oidc_configured: bool
    storage_signed_urls: StorageSignedUrls
    hot: HotConfig
    # Defaulted so a client built against this model still parses an older
    # server's response, which omits ``hotSources`` entirely.
    hot_sources: HotSources | None = None
    version: str
    git_commit: str
    admins: list[AdminMember]


class HotConfigPatch(_Wire):
    """``PATCH /admin/config`` body — every field optional; omitted fields are
    left unchanged. Serialize with ``exclude_none=True`` so the wire body carries
    only the fields the caller sets (matches rust-client's
    ``skip_serializing_if = "Option::is_none"``). Unknown fields are rejected
    server-side (``deny_unknown_fields``).
    """

    allowed_origins: list[str] | None = None
    session_ttl_days: int | None = None
    max_file_size: int | None = None
    idempotency_ttl_ms: int | None = None
    max_tables_per_db: int | None = None
    max_storage_bytes_per_db: int | None = None
    max_subs_per_db: int | None = None
    change_log_max_rows: int | None = None
    per_token_rpm: int | None = None
    per_db_rpm: int | None = None


class OpEvent(_Wire):
    """``GET /admin/ops/recent`` row — one document-op event from the in-memory
    ring. ``kind`` is a lowercase string (``insert``/``patch``/``replace``/
    ``delete``/``upsert``); ``owner`` is ``null`` for admin/machine writes.
    ``seq`` is the 1-based monotonic sequence within the feed instance (dedup
    ring replays by tracking the max ``seq`` seen per ``feed_epoch``; a gap
    means evicted/dropped events, never a reordering), and ``feed_epoch`` is
    the feed's boot-time UUID identity — an epoch change means the counter
    reset (server restart), not dropped events. Dedup key:
    ``(feed_epoch, seq)``."""

    db: str
    table: str
    doc_id: str
    kind: str
    ts: int
    owner: str | None = None
    seq: int
    feed_epoch: str


class CastFailure(_Wire):
    """One row of ``DirectiveReport.cast_failures`` — a value that could not be
    coerced under ``changeType.cast``. Mirrors ``server::migrate::CastFailure``."""

    id: str
    value: Any


class SampleChange(_Wire):
    """One row of ``DirectiveReport.sample_changes`` — a before/after pair for a
    row touched by a migration directive. Mirrors ``server::migrate::SampleChange``."""

    id: str
    before: Any
    after: Any


class DirectiveReport(_Wire):
    """Per-directive outcome. ``castFailures`` and ``sampleChanges`` are
    ``skip_serializing_if = "Vec::is_empty"`` on the server, so they surface as
    optional on the wire (absent when empty). Mirrors
    ``server::migrate::DirectiveReport``."""

    op: str
    affected_rows: int
    cast_failures: list[CastFailure] = Field(default_factory=list)
    sample_changes: list[SampleChange] = Field(default_factory=list)

    @model_serializer(mode="wrap")
    def _drop_empty_lists(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        out = handler(self)
        # Server uses `skip_serializing_if = "Vec::is_empty"` on both lists, so
        # an empty `castFailures`/`sampleChanges` is omitted entirely — the
        # report serializes as `{"op", "affectedRows"}` alone.
        if not out.get("castFailures"):
            out.pop("castFailures", None)
        if not out.get("sampleChanges"):
            out.pop("sampleChanges", None)
        return out


class MigrateResult(_Wire):
    """``POST /admin/db/{db}/migrate`` response. ``schema`` is the post-migration
    derived schema — returned even on ``dryRun`` (with ``applied: false``), so a
    caller can preview the resulting shape. Mirrors ``server::migrate::MigrateResult``.

    The Python attribute is ``schema_`` (trailing underscore) because pydantic v2's
    ``BaseModel`` still carries the deprecated v1 ``.schema()`` method, and a field
    literally named ``schema`` shadows it (pydantic emits a ``UserWarning``). The
    wire alias is the server-contract ``"schema"``.
    """

    applied: bool
    schema_: SchemaDef = Field(alias="schema")
    directives: list[DirectiveReport]


class SchemaHistorySummary(_Wire):
    """One row of ``GET /admin/db/{db}/schema/history`` (newest-first). Mirrors
    ``server::schema_history::HistorySummary``. ``source`` is the event that
    captured the snapshot: ``"push"`` | ``"migrate"`` | ``"restore"``."""

    version: int
    captured_at: int
    source: str
    principal: str | None = None


class SchemaHistoryEntry(SchemaHistorySummary):
    """One full snapshot from ``GET /admin/db/{db}/schema/history/{version}``,
    adding the ``schema`` blob. Mirrors ``server::schema_history::HistoryEntry``.

    ``schema_`` is the raw captured JSON (a serialized ``SchemaDef``), kept as a
    plain dict so an older snapshot never fails to validate. The trailing
    underscore mirrors :class:`MigrateResult` (pydantic v2 reserves ``.schema()``).
    """

    schema_: dict[str, Any] = Field(alias="schema")


class Webhook(_Wire):
    """``GET /admin/db/{db}/webhooks`` row — one registered webhook.

    Mirrors ``server::webhook::Webhook``. ``table`` is ``None`` for an
    all-tables webhook (the server's ``tbl = None``); ``events`` is the
    matched op-name list (``["*"]`` for all events). ``created_at`` is
    epoch-millis. ``secret`` is the per-webhook HMAC signing key (SEC-115);
    the receiver uses it to verify each delivery's ``X-Rtdb-Signature``
    header. Server-generated; surfaced here so an operator can copy it to the
    receiver. ``None`` only before the boot backfill has run (or against an
    older server that omits the field).
    """

    id: int
    db: str
    table: str | None = None
    url: str
    events: list[str]
    created_at: int
    enabled: bool
    secret: str | None = None


class WebhookDelivery(_Wire):
    """``GET /admin/db/{db}/webhooks/{id}/deliveries`` row — one delivery from
    the outbox.

    Mirrors ``server::webhook::DeliveryRow``. ``status`` is ``pending`` /
    ``retrying`` / ``delivered`` / ``failed``. ``next_attempt`` is epoch-millis
    (the due time of the next retry, monotonic under backoff). ``last_error``
    is ``None`` once a delivery succeeds (or before any attempt). ``payload`` is
    the opaque queued JSONB body — passed through verbatim so callers can
    inspect the exact event the worker will/did POST.
    """

    id: int
    attempts: int
    status: str
    next_attempt: int
    last_error: str | None = None
    payload: Any


class AuditEntry(_Wire):
    """``GET /admin/audit`` row — one durable audit-log record.

    Mirrors ``server::audit::AuditEntry``. ``op`` is ``None`` for rows where the
    op kind was not recorded; ``principal`` is ``None`` for system-initiated
    writes (scheduled jobs, TTL reaper — ``owner = None`` at the tap site) where
    no interactive user was involved. ``ts_ms`` is epoch-millis.
    """

    id: int
    ts_ms: int
    db: str
    table: str
    op: str | None = None
    doc_id: str
    principal: str | None = None
    source: str


class SubscriptionsPrincipal(_Wire):
    """Interactive principal on a live subscription row — ``null`` for machine
    tokens, scheduled jobs, and admin bypass (no interactive identity)."""

    user_id: str | None
    email: str | None


class SubscriptionInfo(_Wire):
    """``GET /admin/subscriptions`` row — one live subscription.

    ``read_set_class`` is one of ``point``/``indexed``/``ordered``/``table``
    (the four :class:`subs::ReadSet` variants); ``terminal`` is the query's
    terminal operation (``get``/``count``/``collect``/``unique``/…)."""

    db: str
    table: str
    terminal: str
    read_set_class: str
    principal: SubscriptionsPrincipal | None


class SubscriptionsResponse(_Wire):
    """``GET /admin/subscriptions`` response — live subscription rows plus the
    subscription fan-out counters (rerun/skip totals, per-db breakdown)."""

    subscriptions: list[SubscriptionInfo]
    subs_reruns_total: int
    subs_skips_point_total: int
    subs_skips_indexed_total: int
    subs_skips_ordered_total: int
    subs_missed_pushes_total: int
    per_db: list[DbSubCounters]


class ExplainResult(_Wire):
    """``POST /admin/db/{db}/explain`` response — compiled SQL, params, terminal,
    warnings. Mirrors ``server::query::ExplainResult``."""

    sql: str
    params: list[str]
    terminal: str
    warnings: list[str]
    plan: Any | None = None


class SlowQueryEntry(_Wire):
    """One row of :class:`SlowQueriesResponse.queries` — a single slow-query
    record from the bounded in-memory ring. Mirrors
    ``server::query::SlowQueryEntry``. ``params`` is omitted on the wire when
    redacted by the server (so it deserializes to ``None`` here)."""

    started_at_ms: int
    duration_ms: int
    db: str
    table: str
    terminal: str
    sql: str
    params: list[str] | None = None
    auth_stage_us: int | None = None
    rate_limit_stage_us: int | None = None
    schema_stage_us: int | None = None


class SlowQueriesResponse(_Wire):
    """``GET /admin/slow-queries`` response — the bounded slow-query ring plus the
    config echo (``RTDB_SLOW_QUERY_THRESHOLD_MS`` / ``RTDB_SLOW_QUERY_RING_CAP``).
    Mirrors ``server::query::SlowQueriesResponse``."""

    queries: list[SlowQueryEntry]
    threshold_ms: int
    capacity: int


# --- schema preview (POST /admin/db/{db}/schema/preview) ---


class SchemaPreviewColumnAdd(_Wire):
    """One new column reported by schema preview. ``field_type`` is the
    human-readable field type (e.g. ``string``, ``id<projects>``, ``string?``).
    Mirrors ``server::schema_diff::ColumnAdd``."""

    name: str
    field_type: str


class SchemaPreviewIndexAdd(_Wire):
    """One new index reported by schema preview. Mirrors
    ``server::schema_diff::IndexAdd``."""

    name: str
    fields: list[str]


class SchemaPreviewTableAdd(_Wire):
    """One new table reported by schema preview: its name plus the columns and
    indexes the additive-only push would add. Mirrors
    ``server::schema_diff::TableAdd``."""

    table: str
    columns: list[SchemaPreviewColumnAdd]
    indexes: list[SchemaPreviewIndexAdd]


class SchemaPreviewRejection(_Wire):
    """One rejection reported by schema preview: a drop or type change the DDL
    layer will refuse. ``item`` is the bare column/index name. Mirrors
    ``server::schema_diff::Rejection``."""

    table: str
    item: str
    reason: str


class SchemaPreviewDiff(_Wire):
    """``POST /admin/db/{db}/schema/preview`` response — what an additive-only
    push would ADD and what it would REJECT (drops, type changes). Mirrors
    ``server::schema_diff::SchemaDiff``."""

    added: list[SchemaPreviewTableAdd]
    rejected: list[SchemaPreviewRejection]


# --- storage models (data-plane shapes; shared with the admin storage surface) ---


class UploadResult(_Wire):
    """``POST /api/storage/{db}`` response: server-computed file identity.

    ``content_type`` defaults to ``None`` so an older server omitting the field
    still deserializes (mirrors the rust-client's ``#[serde(default)]``).
    """

    id: str
    sha256: str
    size: int
    content_type: str | None = None


class FileMetadata(_Wire):
    """``GET /api/storage/{db}/{id}/metadata`` response: ``UploadResult`` plus
    the server-recorded ``creationTime``. Also the row shape of the admin
    ``GET /admin/db/{db}/storage`` listing."""

    id: str
    sha256: str
    size: int
    content_type: str | None = None
    creation_time: int


class SignedUrl(_Wire):
    """``GET /api/storage/{db}/{id}/signed-url`` response: a time-limited signed
    serve URL and its absolute expiry (epoch milliseconds)."""

    url: str
    expires_at: int


class ShareGrant(SignedUrl):
    """The newly issued document grant and its public URL."""

    token: str


class QuiesceState(_Wire):
    """Write admission state and generation for a database."""

    quiesced: bool
    generation: int


class PurgePreviewResult(_Wire):
    """``POST /admin/db/{db}/purge`` preview response (no ``confirm`` sent):
    the matching-row count, the ``confirmToken`` to hand back for the delete,
    and the effective per-call ``limit``. Mirrors the phase-shaped
    ``server::admin::purge::PurgeResponse`` preview fields (the server skips
    serializing the confirm-phase fields, so ``extra="forbid"`` is exact)."""

    matching: int
    confirm_token: str = Field(alias="confirmToken")
    limit: int


class PurgeResult(_Wire):
    """``POST /admin/db/{db}/purge`` confirm response: rows deleted in this
    call and whether rows still match (re-run the confirm until ``truncated``
    is ``False``). Mirrors the confirm-phase fields of
    ``server::admin::purge::PurgeResponse``."""

    deleted: int
    truncated: bool


# ``StepResult`` is a ``Union`` alias (no ``model_validate``); route through a
# single ``TypeAdapter`` for the untagged per-step result, mirroring mutation.py
# and the data-plane HTTP clients.
_STEP_RESULT_ADAPTER = TypeAdapter(StepResult)


# Sentinel for ``edit_webhook``'s ``table`` kwarg that distinguishes "caller did
# not pass this kwarg" (``_UNSET`` → omit from the body → server leaves the field
# unchanged) from "caller passed ``None``" (``table=None`` → send JSON ``null``
# → server clears the field). ``edit_webhook`` needs the tri-state —
# ``create_webhook`` treats ``table=None`` as all-tables (matching the server's
# create semantics), so it does not use the sentinel.
# ``update_token``'s ``owner`` kwarg reuses it for the same tri-state.
_UNSET: Any = object()


# --- /admin/stream op-feed frames --------------------------------------------
# Mirrors ts-client's AdminStreamFrame union / rust wire::admin::AdminStreamFrame.


class _AdminStreamFrameBase(BaseModel):
    """Lenient base for stream frames: camelCase wire keys, unknown keys
    IGNORED (unlike :class:`_Wire` — a newer server may add fields to a frame,
    and a known kind skipped over an extra field would drop live traffic)."""

    model_config = ConfigDict(
        extra="ignore",
        populate_by_name=True,
        alias_generator=to_camel,
    )


class AdminOpFrame(_AdminStreamFrameBase):
    """``{"kind": "op", "event": OpEvent}`` — one document op (replay or live)."""

    kind: Literal["op"]
    event: OpEvent


class AdminGaugesFrame(_AdminStreamFrameBase):
    """``{"kind": "gauges", "gauges": MetricsSnapshot}`` — the ~1s server
    metrics snapshot."""

    kind: Literal["gauges"]
    gauges: MetricsSnapshot


AdminStreamFrame = AdminOpFrame | AdminGaugesFrame
"""The ``/admin/stream`` frame union: an op event or a metrics snapshot."""
