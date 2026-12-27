import type { RtDbErrorEnvelope } from "./errors.js";

/**
 * Direction order for index ranges and query sorting.
 */
export type Order = "asc" | "desc";

/** Mirrors server `query::Query` (serde `deny_unknown_fields`). */
export interface QueryJson {
  table: string;
  get?: string;
  index?: string;
  eq?: unknown[];
  gt?: unknown;
  gte?: unknown;
  lt?: unknown;
  lte?: unknown;
  order?: Order;
  take?: number;
  unique?: boolean;
  first?: boolean;
  count?: boolean;
  distinct?: boolean;
  aggregate?: AggregateSpec;
  paginate?: Paginate;
  filter?: FilterExpr;
  search?: SearchQuery;
  vectorSearch?: VectorQuery;
  hybridSearch?: HybridSearchQuery;
  /** Projection: keep only these user fields per result doc. Every
   * `_`-prefixed key (the system fields `_id`/`_creationTime`/`_version` plus
   * synthetics like `_searchSnippet`) is always kept; `[]` is a meaningful
   * system-fields-only (ids-only) view, not treated as absent. Omitted on the
   * wire when unset (full docs) — mirrors server `Query.fields`
   * (`skip_serializing_if = "Option::is_none"`). */
  fields?: string[];
  /** Server-side lookup expansion: resolve an id / id-array field on each
   * result doc into the referenced document(s) of `table`, exposed under the
   * `as` key on the same doc. Depth-1 only; id-equality only. Omitted on the
   * wire when empty — mirrors server `Query.lookups`
   * (`skip_serializing_if = "Vec::is_empty"`). */
  lookups?: LookupSpecJson[];
}

/** Mirrors server `query::LookupSpec` byte-for-byte (camelCase, `as` rename,
 * deny_unknown_fields). */
export interface LookupSpecJson {
  /** Declared field on the query's table: `Id { table }`,
   * `Optional<Id { table }>`, or `Array { element: Id { table } }`. */
  field: string;
  /** The referenced table. Must equal the field's declared `Id.table`. */
  table: string;
  /** Output key on each parent doc (`as` is a reserved word in several
   * client languages; the wire key is the raw `as`). */
  as: string;
  /** Per-parent joined-row cap for an id-ARRAY lookup. Default 100, hard max
   * 1000 (values above are `BAD_REQUEST`). Omitted when unset. */
  cap?: number;
}

/**
 * Parameters for cursor-based query pagination on the wire.
 */
export interface Paginate {
  /**
   * The cursor offset from the last page.
   */
  cursor?: string;
  /**
   * The max number of items to return in this page.
   */
  numItems: number;
}

/**
 * Mirrors server `query::FilterExpr` byte-for-byte: internally tagged by `op`
 * (variant names — `olderThan` is camelCase, the rest lowercase),
 * `deny_unknown_fields`. Leaves compare one declared field to a value (`in` to
 * a non-empty list); `and`/`or` nest arbitrarily; `not` wraps a nested expr;
 * `contains` tests membership of `value` in `doc.field[]` (reverse of `in`);
 * `exists` tests the field is present and non-null; `olderThan` is the
 * execution-time-relative age predicate — valid ONLY in `patchByQuery`/
 * `deleteByQuery` step filters (a declared `number`/`int64` field, `ms >= 0`).
 */
export type FilterExpr =
  | { op: "eq"; field: string; value: unknown }
  | { op: "neq"; field: string; value: unknown }
  | { op: "gt"; field: string; value: unknown }
  | { op: "gte"; field: string; value: unknown }
  | { op: "lt"; field: string; value: unknown }
  | { op: "lte"; field: string; value: unknown }
  | { op: "in"; field: string; values: unknown[] }
  | { op: "and"; exprs: FilterExpr[] }
  | { op: "or"; exprs: FilterExpr[] }
  | { op: "not"; expr: FilterExpr }
  | { op: "contains"; field: string; value: unknown }
  | { op: "exists"; field: string }
  | { op: "olderThan"; field: string; ms: number };

/** Mirrors server `query::SearchMode` byte-for-byte (lowercase variants).
 * `tsquery` is the default (word/stem full-text); `trgm` is case-insensitive
 * substring matching ranked by trigram similarity. An omitted `mode` means
 * `tsquery`; the server and clients never emit an explicit `"tsquery"`. */
export type SearchMode = "tsquery" | "trgm";

/** Mirrors server `query::SearchRankMode` byte-for-byte: tsquery-mode ranking
 * function. An omitted `rankMode` means `ts_rank`. Rejected in trgm mode. */
export type SearchRankMode = "ts_rank" | "ts_rank_cd";

/** Mirrors server `query::SearchQuery` byte-for-byte (camelCase, deny_unknown_fields).
 * `filter` narrows search results server-side via the db-side `FilterExpr` DSL
 * (the full type — not vector search's eq-only map); `mode` selects the match
 * strategy (`tsquery` default | `trgm` substring); `snippet` (FM-31) opts each
 * hit into a `_searchSnippet` ts_headline fragment (`<mark>`-wrapped,
 * server-bounded; tsquery mode only) — all omitted on the wire when absent so
 * existing search requests stay byte-identical. */
export interface SearchQuery {
  index: string;
  query: string;
  filter?: FilterExpr;
  mode?: SearchMode;
  snippet?: boolean;
  /** Tsquery-mode ranking function (`ts_rank` default | `ts_rank_cd`). */
  rankMode?: SearchRankMode;
  /** Trgm-mode similarity floor in `0..=1`; hits scoring below are dropped. */
  minSimilarity?: number;
}

/** Mirrors server `query::AggregateOp` byte-for-byte (lowercase variants).
 * `count` aggregates rows (consumes no aggregate field): a scalar `count` is the
 * number of matching rows; a grouped `count` (`groupBy: true`) is the count per
 * group. */
export type AggregateOp = "sum" | "avg" | "min" | "max" | "count";

/** Mirrors server `query::AggregateSpec` byte-for-byte (camelCase, deny_unknown_fields).
 * `groupBy` defaults false — the server emits `false` even when unset (it uses
 * `#[serde(default)]`, not a skip predicate), but we omit it on the wire when
 * false to match the SDK's omit-when-default convention; the server accepts
 * either form (the field is `#[serde(default)]`). */
export type AggregateGroupBy = boolean | string[];

/** Mirrors server `query::AggregateSpec` byte-for-byte (camelCase, deny_unknown_fields).
 * Wire v2: exactly one of `op` (legacy single scalar op) or `aggregates` (alias
 * to op, evaluated in one pass) must be set; `groupBy` widens from a boolean to
 * `boolean | string[]` — `true` keeps the legacy grouped `{key, value}` shape,
 * a field list groups by those declared index fields and returns
 * `aggregateMultiGroups` rows. */
export interface AggregateSpec {
  /** Legacy single aggregate operation. Exactly one of `op`/`aggregates` is required. */
  op?: AggregateOp;
  /** Wire v2 alias-to-operation map. */
  aggregates?: Record<string, AggregateOp>;
  groupBy?: AggregateGroupBy;
  /** Post-group filter over aggregate values: name to comparison bounds. A name
   * is an `aggregates` alias or, for a single-`op` spec, the op name. Requires
   * `groupBy`; failing groups are dropped before the `MAX_TAKE` group cap. */
  having?: Record<string, AggregateHavingCmp>;
}

/** Mirrors server `query::HavingCmp` (deny_unknown_fields). Bounds on one name
 * AND together; at least one is required. Numeric aggregates only. */
export interface AggregateHavingCmp {
  eq?: number;
  ne?: number;
  gt?: number;
  gte?: number;
  lt?: number;
  lte?: number;
}

/** A grouped aggregate result that hit the `MAX_TAKE` group cap:
 * `{groups, truncated: true}`. Under the cap the result is the bare array. */
export interface AggregateGroupsTruncated<T> {
  groups: T[];
  truncated: true;
}

/** Mirrors server `query::AggregateGroup` byte-for-byte (camelCase). One row
 * from a grouped `aggregate` (`groupBy: true`) terminal. */
export interface AggregateGroup {
  key: unknown;
  value: unknown;
}

/** Wire v2 multi-field/multi-operation grouped aggregate row. */
export interface AggregateMultiGroup {
  keys: unknown[];
  values: Record<string, unknown>;
}

/** Mirrors server `query::VectorSearchQuery` byte-for-byte (camelCase, deny_unknown_fields).
 * `filter` narrows vector-search results server-side via the db-side `FilterExpr` DSL
 * (the full type — the same one `search` and the query-level `.filter()` use, not an
 * eq-only map over the index's `filterFields`); omitted on the wire when absent so
 * existing requests stay byte-identical. */
export interface VectorQuery {
  index: string;
  vector: number[];
  limit: number;
  filter?: FilterExpr;
}

/** Mirrors server `query::HybridSearchQuery` byte-for-byte (camelCase,
 * deny_unknown_fields). Fuses full-text (`search`) and vector (`vectorSearch`)
 * ranking via Reciprocal Rank Fusion; the table must declare BOTH a search
 * index and a vector index. `searchIndex`/`vectorIndex` optionally name the
 * indexes (auto-selected when omitted); `k` is the RRF constant (default 60,
 * omitted on the wire when absent). */
export interface HybridSearchQuery {
  query: string;
  vector: number[];
  limit: number;
  searchIndex?: string;
  vectorIndex?: string;
  k?: number;
}

/** Mirrors server `protocol::ScheduleWhen` byte-for-byte (tag `type`, camelCase). */
export type ScheduleWhen =
  | { type: "afterMs"; ms: number }
  | { type: "runAt"; ms: number }
  | { type: "cron"; expr: string; tz?: string }
  | { type: "interval"; everyMs: number };

/** Mirrors server `protocol::ScheduleInfo` (camelCase; `cron`/`everyMs`/`lastError` omitted when absent; `external` omitted when false — server serde-`default`s it on decode, so old payloads without it still parse). */
export interface ScheduleInfo {
  id: string;
  kind: "oneshot" | "cron" | "interval";
  dueAt: number;
  cron?: string;
  tz?: string;
  everyMs?: number;
  status: "pending" | "running" | "paused" | "error";
  lastError?: string;
  createdAt: number;
  firedCount: number;
  /** True when the job is never executed by the internal scheduler and is served to application workers via the external claim surface (`claimSchedules`) instead. */
  external?: boolean;
  /** Cumulative count of recurring-job windows that elapsed before a fire
   * (e.g. the process was down across one or more fire times). Recurring
   * jobs skip missed windows by design — this is observability, not a
   * policy change. Omitted on the wire when 0, so ordinary jobs' list rows
   * are byte-identical to pre-feature servers. */
  missedCount?: number;
  /** Epoch ms of the last fire at which a missed window was detected. Absent
   * when `missedCount` is 0/absent. */
  lastMissedAt?: number;
}

/** One externally-claimed job returned by `POST /api/schedule/claim`. Mirrors
 * server `protocol::ClaimedSchedule` byte-for-byte (camelCase; `cron`/`everyMs`
 * omitted when absent). `leaseGeneration` is the per-job monotonic fencing
 * token: it increments on every claim (including re-claims after lease
 * expiry), and the worker's complete/retry/fail calls are rejected `CONFLICT`
 * once a newer generation exists. */
export interface ClaimedSchedule {
  id: string;
  kind: "oneshot" | "cron" | "interval";
  /** When the job came due, epoch ms. */
  dueAt: number;
  /** The declarative transaction the worker executes externally. */
  txn: TransactionJson;
  /** The cron expression, for cron jobs. */
  cron?: string;
  /** The cron timezone, when supplied. */
  tz?: string;
  /** The fixed recurrence in ms, for interval jobs. */
  everyMs?: number;
  /** Per-job monotonic fencing token assigned atomically by the claim. */
  leaseGeneration: number;
  /** Lease expiry instant, epoch ms — past this the job is re-claimable. */
  leaseDeadlineMs: number;
}

/** Reply to `POST /api/bulk/delete` (ARC-005): the background bulk delete was
 * accepted and its per-op driver kicked. `matched` is the number of ids the
 * filter froze at submit time; `state` is always `"running"` in this reply —
 * poll {@link BulkOpInfo} via `bulkStatus` for progress. Mirrors server
 * `http_api::bulk::BulkDeleteResponse` byte-for-byte (camelCase). */
export interface BulkOpAccepted {
  opId: string;
  matched: number;
  state: string;
}

/** Poll reply for `GET /api/bulk/{id}?db=` (ARC-005). `matched` is the frozen
 * id count; `deleted` the cumulative rows removed so far. `error` is present
 * ONLY when `state` is `"failed"` (the server `skip_serializing_if`s it —
 * running/complete payloads carry no `error` key at all). Mirrors server
 * `http_api::bulk::BulkStatusResponse` byte-for-byte (camelCase). */
export interface BulkOpInfo {
  id: string;
  state: "running" | "complete" | "failed";
  matched: number;
  deleted: number;
  error?: string;
}

// ---- Change feed wire types --------------------------------------------------
//
// Mirror server `change_log::ChangeRow` / `protocol::ChangeFeedResponse`
// byte-for-byte (camelCase). See the change-feed design spec
// (`docs/superpowers/specs/2026-09-19-change-feed-design.md`).

/** The net kind of one `(table, docId)` touch within a committed transaction —
 * the LAST op applied to that id (lowercase wire form, same set as `OpKind`). */
export type ChangeOpKind = "insert" | "patch" | "replace" | "delete" | "upsert";

/** One committed document op from `GET /api/db/{db}/changes`. `doc` is the
 * id's end-of-transaction post-image, or `null` when the id has no visible
 * end state (a delete — hard or soft — or a txn-local insert+delete); the
 * consumer re-fetches the id and treats a miss as a deletion. `ts` is the commit wall clock, epoch ms. */
export interface ChangeOp {
  seq: number;
  table: string;
  docId: string;
  kind: ChangeOpKind;
  doc: Record<string, unknown> | null;
  ts: number;
}

/** One page of the resumable per-db change feed. `nextSeq` is the cursor to
 * resume from: the last returned op's `seq` when the server cut the page (by
 * `limit` or by size, so the op count does not say which),
 * otherwise `head` (the log's current end) — so `while (nextSeq < head)`
 * stays live for filtered and tail pages alike. `logId` identifies the log
 * itself; a change means the db was dropped and recreated under the same
 * name (seqs restarted at 0) and the consumer must resync: request with no
 * `since` and keep `head` and `logId`, re-read the mirrored data, then resume
 * from `since: head`. */
export interface ChangeFeedResponse {
  ops: ChangeOp[];
  nextSeq: number;
  head: number;
  logId: string;
}

// ---- Workflow wire types (FM-29) --------------------------------------------
//
// Mirror server `protocol`'s workflow family byte-for-byte (camelCase,
// deny_unknown_fields; optional fields omitted on the wire when absent).
// See `server/src/protocol.rs` for the authoritative shapes.

/** Per-step retry policy. `maxAttempts` counts TOTAL attempts — the first try
 * included. Defaults when a step omits `retry` (server `StepRetry::default`):
 * 3 attempts, 1s initial backoff doubling to a 60s cap. */
export interface StepRetry {
  maxAttempts: number;
  initialRetryMs?: number;
  maxRetryMs?: number;
}

/** An `awaitSignal` step's wait declaration: park the run until a signal
 * named `name` is delivered; `timeoutMs` bounds each wait attempt (omitted =
 * wait indefinitely, cancel is the escape). Mirrors server
 * `protocol::AwaitSignalSpec`. */
export interface AwaitSignalSpec {
  name: string;
  timeoutMs?: number;
}

/** One workflow step: either an ordinary `Transaction` or an
 * {@link AwaitSignalSpec} wait (exactly one — the server's `validate_spec`
 * enforces it), plus policy. The txn may itself carry `schedule`/
 * `cancelSchedule` steps (FM-28 rules apply). */
export interface WorkflowStepSpec {
  txn?: TransactionJson;
  awaitSignal?: AwaitSignalSpec;
  retry?: StepRetry;
  sleepBeforeMs?: number;
}

/** A submitted workflow definition. Stored verbatim per run — a run snapshots
 * its spec, so template edits never drift a live run. */
export interface WorkflowSpec {
  name: string;
  steps: WorkflowStepSpec[];
}

/** Run lifecycle, snake_case on the wire (mirrors server `WorkflowStatus`).
 * `waiting` marks a run parked at an `awaitSignal` step. */
export type WorkflowStatus = "pending" | "running" | "success" | "failed" | "cancelled" | "waiting";

/** Terminal record for one step: completed successfully, or exhausted its
 * retries (`status: "failed"`). Individual retried attempts are NOT recorded —
 * the `attempts` count carries them. `error` omitted unless failed. `signal`
 * carries the delivered payload verbatim, present only on a signal-satisfied
 * success outcome. */
export interface StepOutcome {
  stepIndex: number;
  status: "success" | "failed";
  attempts: number;
  at: number;
  error?: string;
  signal?: unknown;
}

/** List/get projection of one run. `sleepUntil`/`lastError`/`startedAt`/
 * `finishedAt` omitted on the wire when absent, as are `waitingFor`/
 * `waitedSince` (present only while `status === "waiting"` — every leave-
 * `waiting` transition clears them). */
export interface WorkflowInfo {
  id: string;
  name: string;
  status: WorkflowStatus;
  currentStep: number;
  stepCount: number;
  attempts: number;
  sleepUntil?: number;
  lastError?: string;
  waitingFor?: string;
  waitedSince?: number;
  createdAt: number;
  updatedAt: number;
  startedAt?: number;
  finishedAt?: number;
}

/** `GET /admin/db/{db}/workflows/{id}` shape: the info row flattened (server
 * `#[serde(flatten)]`) plus the per-step outcome trail. */
export interface WorkflowInfoFull extends WorkflowInfo {
  stepOutcomes: StepOutcome[];
}

/** Mirrors server `PaginatedResult` (cursor-based pagination). */
export interface PaginatedResultJson {
  docs: unknown[];
  nextCursor?: string;
}

export type QueryResultJson =
  | { type: "doc"; value: unknown | null }
  | { type: "docs"; value: unknown[] }
  | { type: "count"; value: number }
  | { type: "distinct"; value: unknown[] }
  | { type: "aggregate"; value: unknown }
  | { type: "aggregateGroups"; value: AggregateGroup[] | AggregateGroupsTruncated<AggregateGroup> }
  | { type: "aggregateMulti"; value: Record<string, unknown> }
  | {
      type: "aggregateMultiGroups";
      value: AggregateMultiGroup[] | AggregateGroupsTruncated<AggregateMultiGroup>;
    }
  | { type: "paginated"; value: PaginatedResultJson };

/**
 * Mirrors server `http_api::BatchQueryOutcome`. `result` is the raw untagged
 * `QueryResult` value (the server serializes `QueryResult` with
 * `#[serde(untagged)]`, so the on-wire form is the bare value — `null`, a doc,
 * an array of docs, a count number, a `{docs,nextCursor}`, etc. — matching how
 * `RtDbHttpClient.query<R>` types its return as a caller-chosen `R`). A batch
 * spans terminals, so the caller narrows each slot. `error` reuses the standard
 * `{code, message}` envelope.
 */
export type BatchQueryOutcomeJson =
  | { ok: true; result: unknown }
  | { ok: false; error: { code: string; message: string } };

/** Referential action applied to child rows when the referenced parent row is
 * hard-deleted (FM-33). Carried on the CHILD table's `id` field as an additive
 * `onDelete` wire key; the cascade executes app-level on the server (not a SQL
 * FK) so every cascaded row is a first-class op-feed entry. Mirrors server
 * `schema::OnDeleteAction` (camelCase wire values). */
export type OnDeleteAction = "cascade" | "restrict" | "setNull";

/** Exact equality assertion on one document field, using literal object keys. */
export interface FieldExpectationJson {
  /** Object keys from a declared root field. Array indexing is not supported. */
  path: string[];
  /** Exact required value. Missing fields never match, including when this is null. */
  value: unknown;
}

/** Mirrors server `txn::Step` (tag `op`, camelCase; document steps carry
 * `table`, the control-flow steps — `schedule`/`cancelSchedule` (FM-28) and
 * `startWorkflow`/`cancelWorkflow` (FM-29) — do not). */
export type StepJson =
  | { op: "insert"; table: string; doc: Record<string, unknown> }
  | { op: "patch"; table: string; id: string; fields: Record<string, unknown> }
  | {
      op: "adjustCounter";
      table: string;
      id: string;
      field: string;
      delta: number;
      min?: number;
      max?: number;
      expected?: Record<string, unknown>;
    }
  | { op: "replace"; table: string; id: string; doc: Record<string, unknown> }
  | { op: "delete"; table: string; id: string }
  | { op: "undelete"; table: string; id: string }
  | { op: "expectVersion"; table: string; id: string; version: number }
  | { op: "expectFields"; table: string; id: string; expected: FieldExpectationJson[] }
  | { op: "expectBefore"; deadlineMs: number }
  | { op: "expectAbsent"; table: string; index: string; eq: unknown[] }
  | {
      /** Abort with `PRECONDITION_FAILED` when ANY live row of `table` matches
       * `filter` (including rows written by earlier steps of the same txn).
       * The filter surface is the by-query one, so `olderThan` is allowed. */
      op: "expectNoMatch";
      table: string;
      filter: FilterExpr;
    }
  | {
      /** Insert many documents in one step (at most 1000; atomic). Result is
       * `{ ids }` in doc order. */
      op: "insertMany";
      table: string;
      docs: Record<string, unknown>[];
    }
  | {
      /** Upsert many documents, each resolved through the full equality on
       * `index` (eq values read from the doc itself); at most 1000. Result is
       * `{ ids, inserted }` in doc order. */
      op: "upsertMany";
      table: string;
      index: string;
      docs: Record<string, unknown>[];
    }
  | {
      op: "upsert";
      table: string;
      index: string;
      eq: unknown[];
      insert: Record<string, unknown>;
      patch: Record<string, unknown>;
    }
  | {
      op: "patchByQuery";
      table: string;
      filter: FilterExpr;
      patch: Record<string, unknown>;
      limit?: number;
    }
  | {
      op: "deleteByQuery";
      table: string;
      filter: FilterExpr;
      limit?: number;
    }
  | {
      op: "schedule";
      when: ScheduleWhen;
      txn: TransactionJson;
      /** External-claim job mode: when set, the job is never executed by the
       * server's internal scheduler — an application worker claims it via
       * `POST /api/schedule/claim` and finalizes with the returned
       * `leaseGeneration` fencing token. Omitted = ordinary internal job. */
      external?: true;
    }
  | { op: "cancelSchedule"; id: string }
  | { op: "startWorkflow"; spec: WorkflowSpec }
  | { op: "cancelWorkflow"; id: string };

/**
 * Structured wire envelope for multi-step transaction mutations.
 */
export interface TransactionJson {
  /**
   * List of mutation steps.
   */
  steps: StepJson[];
}

// ---- Migration wire types ---------------------------------------------------
//
// Mirror server `migrate::*` byte-for-byte: the `Directive` enum (tag `op`,
// camelCase, `deny_unknown_fields` — the same shape contract as `StepJson`),
// `Cast`, `MigrateRequest`, `MigrateResult`, `DirectiveReport`, `CastFailure`,
// `SampleChange`. See `server/src/migrate.rs` for the authoritative shapes.

/** Mirrors server `migrate::Cast` (camelCase): the closed set of sound coercions
 * accepted by `Directive::ChangeType`. */
export type Cast = "toString" | "toNumber" | "toInt64" | "toBoolean";

// ---- ValueExpr (ENH-020 / SEC-107) ------------------------------------------
//
// Mirror server `migrate::ValueExpr` byte-for-byte: a closed, typed expression
// grammar for `Directive::EvalExpr`'s backfill expression. Internally tagged by
// `op` (camelCase variant names), `deny_unknown_fields` — the same shape
// contract as `FilterExpr`. There is deliberately no subquery node, no
// function-call-by-name node, and no raw-SQL escape; the only way to reach raw
// SQL is the deprecated `Legacy(String)` arm of `EvalExpr.expr`, gated to the
// root admin_key. See `server/src/migrate.rs` for the authoritative shapes.

/** One branch of `ValueExprJson.case`. Mirrors server `migrate::CaseWhen`
 * (camelCase, deny_unknown_fields): `{ when: FilterExpr, then: ValueExpr }`. */
export interface CaseWhenJson {
  when: FilterExpr;
  then: ValueExprJson;
}

/** Mirrors server `migrate::ValueExpr` byte-for-byte (tag `op`, camelCase,
 * `deny_unknown_fields`). The 14 variants: field/literal (leaves), concat/add/
 * sub/mul/div/coalesce (n-ary and binary composites), lower/upper/trim (text),
 * cast (scalar coercion reusing {@link Cast}), now (current timestamp), and
 * case (conditional, whose `when` arms are {@link FilterExpr} predicates). */
export type ValueExprJson =
  | { op: "field"; field: string }
  | { op: "literal"; value: unknown }
  | { op: "concat"; parts: ValueExprJson[] }
  | { op: "add"; left: ValueExprJson; right: ValueExprJson }
  | { op: "sub"; left: ValueExprJson; right: ValueExprJson }
  | { op: "mul"; left: ValueExprJson; right: ValueExprJson }
  | { op: "div"; left: ValueExprJson; right: ValueExprJson }
  | { op: "coalesce"; parts: ValueExprJson[] }
  | { op: "lower"; value: ValueExprJson }
  | { op: "upper"; value: ValueExprJson }
  | { op: "trim"; value: ValueExprJson }
  | { op: "cast"; value: ValueExprJson; to: Cast }
  | { op: "now" }
  | { op: "case"; whens: CaseWhenJson[]; otherwise: ValueExprJson };

/** Mirrors server `migrate::Directive` byte-for-byte (tag `op`, camelCase,
 * `deny_unknown_fields`). `evalExpr.where` is the wire alias for the server's
 * `where_clause` field (serde `rename = "where"`).
 *
 * `evalExpr` is dual-accept (ENH-020, structurally closing SEC-107): `expr` is
 * either a typed {@link ValueExprJson} (the safe, all-literals-bound path) or a
 * legacy raw-SQL string (deprecated, gated to the root admin_key on the server);
 * `where` is either a typed {@link FilterExpr} or a legacy raw-SQL predicate
 * string. The two sources may not mix — typed `expr` requires typed `where`,
 * legacy `expr` requires legacy `where`. The legacy string form is accepted for
 * one deprecation cycle, then removed. */
export type DirectiveJson =
  | { op: "renameField"; table: string; from: string; to: string }
  | { op: "renameTable"; from: string; to: string }
  | {
      op: "changeType";
      table: string;
      field: string;
      to: FieldTypeJson;
      cast: Cast;
      default?: unknown;
    }
  | { op: "dropField"; table: string; field: string }
  | { op: "dropTable"; name: string }
  | { op: "dropIndex"; table: string; name: string }
  | { op: "setDefault"; table: string; field: string; value: unknown }
  | {
      op: "evalExpr";
      table: string;
      set: string;
      expr: ValueExprJson | string;
      where?: FilterExpr | string;
    };

/** Mirrors server `migrate::MigrateRequest` (camelCase; `dryRun` is
 * `#[serde(default)]` false). */
export interface MigrateRequestJson {
  directives: DirectiveJson[];
  dryRun?: boolean;
}

/** Mirrors server `migrate::CastFailure` (camelCase). */
export interface CastFailureJson {
  id: string;
  value: unknown;
}

/** Mirrors server `migrate::SampleChange` (camelCase). */
export interface SampleChangeJson {
  id: string;
  before: unknown;
  after: unknown;
}

/** Mirrors server `migrate::DirectiveReport` (camelCase). `castFailures` and
 * `sampleChanges` are `skip_serializing_if = "Vec::is_empty"` on the server, so
 * they surface as optional on the wire (absent when empty). */
export interface DirectiveReportJson {
  op: string;
  affectedRows: number;
  castFailures?: CastFailureJson[];
  sampleChanges?: SampleChangeJson[];
}

/** Mirrors server `migrate::MigrateResult` (camelCase). `schema` is the
 * post-migration derived schema — returned even on `dryRun` (with
 * `applied: false`), so a caller can preview the resulting shape. */
export interface MigrateResultJson {
  applied: boolean;
  schema: SchemaJson;
  directives: DirectiveReportJson[];
}

/** Mirrors server `schema_history::HistorySummary` (camelCase). One row in
 * `GET /admin/db/{db}/schema/history` — no `schema` blob, just the metadata
 * needed to pick a version to inspect or restore. `source` is the event that
 * captured the snapshot: `push` (push-schema), `migrate`, or `restore`. */
export interface SchemaHistoryEntrySummary {
  version: number;
  capturedAt: number;
  source: "push" | "migrate" | "restore";
  principal: string | null;
}

/** Mirrors server `schema_history::HistoryEntry` (camelCase). Adds the full
 * `schema` blob — returned by `GET /admin/db/{db}/schema/history/{version}`. */
export interface SchemaHistoryEntry extends SchemaHistoryEntrySummary {
  schema: SchemaJson;
}

/**
 * Whether an `AuthedUser` resolved from an interactive OAuth session or a
 * per-database machine token. Mirrors server `protocol::UserKind` (ARC-009):
 * narrows the prior unbounded `string` so TS consumers get exhaustiveness.
 */
export type AuthedUserKind = "user" | "machine";

/**
 * Structured representation of the authenticated user's session profile.
 */
export interface AuthedUser {
  /**
   * The authentication provider kind.
   */
  kind: AuthedUserKind;
  /**
   * The user's email address.
   */
  email?: string | null;
  /**
   * The user's display name.
   */
  name?: string | null;
  /** GitHub login. Absent on the wire for machine tokens / non-GitHub users. */
  githubLogin?: string | null;
  /** GitHub numeric id, paired with `githubLogin`. */
  githubId?: number | null;
  /** Stable opaque identity of a validated user principal (rtdb_auth.users.id). Absent on the wire for machine tokens. Never the raw provider subject. */
  userId?: string | null;
  /** The bearer-mode session's public id, present only when the validated session row carries a stamped revoke capability (the /auth/session/verify binding target). Cookie-mode and machine principals omit the key. */
  sessionId?: string | null;
}

/** One entry in a presence room's member list. Mirrors server
 * `protocol::PresenceMember` byte-for-byte (camelCase). `connectionId` is the
 * opaque, unique-per-session key; `user` carries display identity; `state` is
 * an opaque client-supplied blob (always present on the wire — the server
 * serializes `serde_json::Value` even when it is JSON `null`). */
export interface PresenceMember {
  connectionId: string;
  user: AuthedUser;
  state: unknown;
}

/**
 * The wire protocol version this client speaks (ARC-013). Sent as
 * `protocolVersion` on the WS `auth` frame and as the `X-Rtdb-Protocol` HTTP
 * header; a server whose `PROTOCOL_VERSION` is older rejects a value greater
 * than its own with `UNSUPPORTED_PROTOCOL`. Mirrors server
 * `protocol::PROTOCOL_VERSION`.
 *
 * v3 (2026-09-22) adds the `presenceDelta` server frame: a v3+ server emits
 * it only to connections that negotiated this version; every other
 * connection keeps receiving full `presenceSnapshot` frames.
 */
export const PROTOCOL_VERSION = 3;

/** Client -> server WS vocabulary. Tags/fields match server `protocol::ClientMessage`. */
export type ClientMessage =
  | { type: "auth"; token?: string; db: string; protocolVersion?: number }
  | { type: "subscribe"; queryId: string; query: QueryJson }
  | { type: "unsubscribe"; queryId: string }
  | { type: "mutate"; mutId: string; idempotencyKey?: string; txn: TransactionJson }
  | {
      type: "schedule";
      scheduleId: string;
      when: ScheduleWhen;
      txn: TransactionJson;
      external?: true;
    }
  | { type: "cancelSchedule"; scheduleId: string; id: string }
  | { type: "pauseSchedule"; scheduleId: string; id: string }
  | { type: "resumeSchedule"; scheduleId: string; id: string }
  | { type: "listSchedules"; scheduleId: string }
  | { type: "startWorkflow"; workflowId: string; spec: WorkflowSpec }
  | { type: "cancelWorkflow"; workflowId: string; id: string }
  | { type: "signalWorkflow"; workflowId: string; id: string; name: string; payload?: unknown }
  | { type: "listWorkflows"; workflowId: string; status?: WorkflowStatus }
  | { type: "presence"; room: string; state?: unknown }
  | { type: "presenceState"; room: string; state: unknown; ttlMs?: number }
  | { type: "leavePresence"; room: string }
  | {
      type: "feedSubscribe";
      feedId: string;
      /** Stream ops with `seq > since`; omitted = start at the current head. */
      since?: number;
      /** The `feedEpoch` the cursor came from; a mismatch answers `CURSOR_EXPIRED`. */
      feedEpoch?: string;
      /** Table filter; omitted on the wire when empty (= all tables). */
      tables?: string[];
    }
  | { type: "feedAck"; feedId: string; seq: number }
  | { type: "feedUnsubscribe"; feedId: string }
  | { type: "ping" };

/** Server -> client WS vocabulary. Tags/fields match server `protocol::ServerMessage`. */
export type ServerMessage =
  | { type: "authOk"; user: AuthedUser; protocolVersion?: number }
  | { type: "authErr"; error: RtDbErrorEnvelope }
  | {
      /** A protocol violation on an authenticated connection (undecodable,
       * out-of-order, oversized, or over-rate frame). Sent once, then the
       * socket closes with 4400 — not a credential failure. */
      type: "protocolErr";
      error: RtDbErrorEnvelope;
    }
  | { type: "queryUpdate"; queryId: string; result: unknown }
  | { type: "mutateOk"; mutId: string; results: unknown[] }
  | { type: "mutateErr"; mutId: string; error: RtDbErrorEnvelope }
  | { type: "subscribeErr"; queryId: string; error: RtDbErrorEnvelope }
  | { type: "scheduleOk"; scheduleId: string; id: string }
  | { type: "scheduleErr"; scheduleId: string; error: RtDbErrorEnvelope }
  | { type: "scheduleAck"; scheduleId: string; ok: boolean; error?: RtDbErrorEnvelope }
  | { type: "listSchedulesOk"; scheduleId: string; schedules: ScheduleInfo[] }
  | { type: "startWorkflowOk"; workflowId: string; info: WorkflowInfo }
  | { type: "startWorkflowErr"; workflowId: string; error: RtDbErrorEnvelope }
  | { type: "workflowAck"; workflowId: string; ok: boolean; error?: RtDbErrorEnvelope }
  | { type: "listWorkflowsOk"; workflowId: string; workflows: WorkflowInfo[] }
  | { type: "presenceSnapshot"; room: string; members: PresenceMember[] }
  | {
      type: "presenceDelta";
      room: string;
      /** Per-room monotonic counter; proves delta-to-delta contiguity only. */
      seq: number;
      /** Omitted on the wire when empty (`skip_serializing_if`). */
      joined?: PresenceMember[];
      /** Omitted on the wire when empty. */
      left?: string[];
      /** Omitted on the wire when empty. */
      stateChanged?: PresenceMember[];
    }
  | { type: "presenceErr"; room: string; error: RtDbErrorEnvelope }
  | { type: "feedEvents"; feedId: string; feedEpoch: string; ops: ChangeOp[]; head: number }
  | { type: "feedErr"; feedId: string; error: RtDbErrorEnvelope }
  | { type: "pong" };

/** Mirrors server `schema::FieldType` (tag `type`). */
export type FieldTypeJson =
  | { type: "string" }
  | { type: "number" }
  | { type: "boolean" }
  | { type: "null" }
  | { type: "id"; table: string; onDelete?: OnDeleteAction }
  | { type: "literal"; value: string | number | boolean }
  | { type: "optional"; inner: FieldTypeJson }
  | { type: "union"; variants: FieldTypeJson[] }
  | { type: "array"; element: FieldTypeJson }
  | { type: "object"; fields: Record<string, FieldTypeJson> }
  | { type: "int64" }
  | { type: "bytes" }
  | { type: "any" }
  | { type: "record"; value: FieldTypeJson }
  | { type: "vector"; dimensions: number };

/** Distance metric for a vector index. Lives on the index spec, not the query.
 * `cosine` is the default and is omitted on the wire so existing schemas serialize
 * unchanged. */
export type DistanceMetric = "cosine" | "l2" | "ip";

/** Mirrors server `schema::VectorIndexSpec` byte-for-byte (camelCase). `filterFields`
 * is omitted on the wire when the index declares none. `metric` is omitted when it
 * equals the default `cosine`. */
export interface VectorIndexSpec {
  dimensions: number;
  filterFields?: string[];
  metric?: DistanceMetric;
}

/**
 * Structured index definition layout on the wire.
 */
export interface IndexJson {
  /**
   * Unique name identifying this index.
   */
  name: string;
  /**
   * Table fields compiled into the index keys, in order.
   */
  fields: string[];
  /** `true` marks a full-text search index; omitted on the wire for ordinary btree indexes. */
  search?: boolean;
  /** FM-30: `true` on a search index additionally builds a trigram GIN over
   * its text `fields`, enabling `search`'s `mode: "trgm"` (substring matching)
   * on this index. Legal only alongside `search: true`. Omitted on the wire
   * when false so existing schemas deserialize unchanged. Create-time-only —
   * deliberately NOT compared by destructive-change detection (like
   * `softDelete`) because the server grandfathers it on push for a search
   * index that predates the flag (see `core::engine::grandfather_trgm`). */
  trgm?: boolean;
  /** Present marks a vector index; omitted otherwise. */
  vector?: VectorIndexSpec;
  /** `true` compiles to `CREATE UNIQUE INDEX` over the declared `fields` (no
   * trailing tiebreaker column — uniqueness is on `fields` only). Omitted when
   * false so existing schemas deserialize unchanged. Btree-only (rejected
   * alongside `search`/`vector` by the server). */
  unique?: boolean;
  /** Optional partial-index predicate (`CREATE INDEX … WHERE`). Same `FilterExpr`
   * type as the query-time `filter()` terminal. Omitted when absent. Wire key is
   * `where` (Rust keyword ⇒ raw identifier on the server). */
  where?: FilterExpr;
  /** Optional Postgres `regconfig` name (e.g. `"english"`, `"simple"`,
   * `"spanish"`) selecting the FTS dictionary the server uses to tsvectorize
   * this index's `fields`. Omitted on the wire when absent (the server default
   * behaves as `english`). Search-only. */
  language?: string;
}

/** Declarative document TTL (auto-expiry). `field` names a declared numeric
 * field whose value is each document's absolute epoch-ms expiry;
 * `defaultDurationMs` stamps the field at insert time when the document omits
 * it. Mirrors the server `TtlDef` (camelCase wire keys). Omitted on the wire
 * when the table has no TTL. */
export interface TtlDef {
  field: string;
  defaultDurationMs?: number;
}

/**
 * Structured database table definition schema on the wire.
 */
export interface TableJson {
  /**
   * Schema definition of the table fields.
   */
  fields: Record<string, FieldTypeJson>;
  /**
   * Optional indexes defined on the table.
   */
  indexes?: IndexJson[];
  /** Opt-in per-row authorization: names a declared string-compatible field
   * whose value is the owning user's id. Server-enforced; clients only declare
   * it. Omitted on the wire when unset. */
  ownerField?: string;
  /** Opt-in extension of `ownerField`: names a declared array-of-strings (or
   * array-of-id) field whose values are additional user ids that may
   * read/mutate the row (owner OR collaborator). May be declared alone.
   * Omitted on the wire when unset. */
  collaboratorsField?: string;
  /** Opt-in document TTL: names a declared numeric field whose value is each
   * document's absolute epoch-ms expiry. `defaultDurationMs` stamps the field
   * at insert time when the document omits it. Server-enforced; clients only
   * declare it. Omitted on the wire when unset. */
  ttl?: TtlDef;
  /** Opt-in server-stamped last-write time (FM-36): names a declared
   * `number` or `int64` field the server stamps with the current epoch-ms on
   * every version-bumping write (insert, patch, replace, upsert both
   * branches, patchByQuery, cascade setNull), overwriting any client-supplied
   * value — a JSON number on `number`, a decimal string on `int64` (the int64
   * wire convention). Must differ from `ttl.field`. No index required.
   * Server-enforced; clients only declare it. Omitted on the wire when
   * unset. */
  updatedAtField?: string;
  /** Opt-in server-assigned per-table monotonic counter (FM-37): names a
   * declared `int64` field stamped from a per-table Postgres sequence on
   * insert (and upsert's insert branch) with the next value as a decimal
   * string (the int64 wire convention), overwriting any client-supplied
   * value. Immutable after insert — a patch or replace that changes the
   * stored value is rejected. Must be declared `int64` exactly and differ
   * from `ttl.field` and `updatedAtField`. Legal in a unique index (the
   * ticket-number guarantee); gaps are possible on rolled-back transactions.
   * Server-enforced; clients only declare it. Omitted on the wire when
   * unset. */
  autoIncrementField?: string;
  /** Opt-in per-row authorization predicate (Model C). A general `FilterExpr`
   * over this table's declared doc fields and the principal's markers
   * (`{"$user":true}` / `{"$email":true}`). Enforced on the same
   * read/write/subscription seams as `ownerField`; additive to it. Marker
   * values are valid only here — client `.filter()` queries reject them.
   * Server-enforced; clients only declare it. Omitted on the wire when unset. */
  authorize?: FilterExpr;
  /** Field-level default values (FM-32): a map of declared field name →
   * literal JSON value stamped onto a NEW document that omits the key (insert,
   * replace, and upsert's insert branch — never patch, upsert-update, or
   * patchByQuery). Push-time-validated server-side (each key must be a declared
   * field of the table; values non-null and matching the field's type);
   * clients only declare it. Omitted on the wire when the table declares
   * none. */
  defaults?: Record<string, unknown>;
  /** Declarative per-field write constraints: field name → constraint set.
   *  `min`/`max` are legal only on number/int64 fields and compare
   *  INCLUSIVELY; `minLength`/`maxLength`/`pattern` only on string
   *  (`pattern` is an unanchored search). Null and absent values never
   *  violate. Enforced on the write path only (server + in-memory engine);
   *  push-time-validated server-side (a misapplied constraint or an invalid
   *  regex fails the push naming the field). Omitted on the wire when the
   *  table declares none. */
  constraints?: Record<string, FieldConstraintsJson>;
  /** Computed fields (ENH-028): declared field name → {@link ValueExprJson}.
   * The server re-evaluates each expression on every write and stores the
   * result in the doc (overwriting any client-supplied value — the
   * `ownerField` authority model); a null result removes the key. Push-time
   * validation (`validate_computed`): keys must be declared non-stamped fields,
   * referenced fields declared and non-computed, `Case.whens` reject principal
   * markers, and a statically-known result kind must be acceptable to the
   * field's type. Omitted on the wire when the table declares none. */
  computed?: Record<string, ValueExprJson>;
  /** Opt-in soft delete (FM-33): `delete`/`deleteByQuery` stamp an internal
   * `deleted_at` instead of removing the row — the row becomes invisible to
   * every read terminal, eq-lookup, and unique index, and an `undelete` step
   * restores it. `true` only; omitted on the wire when false. Server-enforced;
   * clients only declare it. */
  softDelete?: boolean;
  /** Append-only table: every step except `insert`/`insertMany` that targets
   * it fails with `SCHEMA_VIOLATION` (schema-driven cascade/TTL removal is
   * exempt). `true` only; omitted on the wire when false. */
  insertOnly?: boolean;
  /** Optional human-readable description of the table, surfaced by the
   * dashboard's schema/data-browser views. Pure metadata: it changes no
   * validation, no DDL, and is not compared by the server's additive-push
   * gate, so editing it is an ordinary additive push. Omitted on the wire
   * when unset. */
  description?: string;
  /** Optional per-field descriptions keyed by declared field name, surfaced
   * as column tooltips in the dashboard's data browser. Pure metadata like
   * {@link TableJson.description}: no validation, no DDL, not compared by
   * the push gate. Omitted on the wire when the table declares none. */
  fieldDescriptions?: Record<string, string>;
}

/** One field's declared write constraints (see {@link TableJson.constraints}).
 *  All keys optional; an empty object is legal but a no-op. Bounds are JSON
 *  numbers (integer-valued on int64 fields — exact i64 compare server-side). */
export interface FieldConstraintsJson {
  /** Inclusive lower bound (number/int64). */
  min?: number;
  /** Inclusive upper bound (number/int64). */
  max?: number;
  /** Inclusive minimum string length. */
  minLength?: number;
  /** Inclusive maximum string length. */
  maxLength?: number;
  /** Unanchored regex the value must match (search, not full match). */
  pattern?: string;
}

/**
 * Structured representation of the full database schema layout on the wire.
 */
export interface SchemaJson {
  /**
   * Mapping of table name to table schema.
   */
  tables: Record<string, TableJson>;
}
