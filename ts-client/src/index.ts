/**
 * `@parcom/par-rt-db` — TypeScript client for [par-rt-db](https://github.com/paulrobello/par-rt-db).
 *
 * Speaks the server's declarative query/transaction protocol over WebSocket
 * (reactive — `RtDbClient`) and HTTP (one-shot — `RtDbHttpClient`); ships an
 * admin control-plane client (`RtDbAdminClient`), React bindings
 * (`RtDbProvider`, `useQuery`, `useMutation`, `usePresence`, …), a schema
 * builder (`defineSchema`/`defineTable`/`t`) that is both pushed to the server
 * and the source of inferred types, and an in-memory test harness
 * (`InMemoryRtDbClient`) that mirrors server query/transaction/subscription
 * semantics with no network.
 *
 * No codegen: the schema object is both pushed to the server and the source of
 * inferred types. This module is the public entry point — re-exports the
 * surface from the surrounding modules (`./client.js`, `./http.js`,
 * `./admin.js`, `./schema.js`, `./query.js`, `./mutation.js`,
 * `./migration.js`, `./optimistic.js`, `./retry.js`, `./pagination.js`,
 * `./in_memory/index.js`, `./protocol.js`, `./errors.js`).
 *
 * @example
 * ```typescript
 * import { RtDbClient, createApi, defineSchema, defineTable, t } from "@parcom/par-rt-db";
 *
 * const schema = defineSchema({
 *   items: defineTable({ title: t.string() }).index("by_title", ["title"]),
 * });
 * const api = createApi(schema);
 * const client = new RtDbClient({ url: "wss://rtdb.example.com", db: "kanban" });
 * ```
 */

export const VERSION = "1.2.0";

export type {
  AdminMember,
  AdminStreamFrame,
  AuditEntry,
  BackupFile,
  BackupsListResponse,
  ConfigResponse,
  CreateEnrollmentGrantOptions,
  CreateWebhookOptions,
  DbQuotaCounters,
  DbStats,
  DbSubCounters,
  DbWorkflowStatusCounts,
  EditWebhookOptions,
  EnrollmentGrant,
  EnrollResult,
  ExplainResult,
  GetAuditOptions,
  HostCapability,
  HotConfig,
  HotConfigPatch,
  HotSources,
  LatencyStats,
  ListDeliveriesOptions,
  MergeConflict,
  MergeDbResult,
  MergeReport,
  MetricsSnapshot,
  InsertRule,
  InsertValues,
  MintTokenOptions,
  OpEvent,
  OpEventKind,
  PresenceRoomInspect,
  PresenceRoomsResponse,
  PurgeOptions,
  PurgePreview,
  PurgeResult,
  RestoreResult,
  RtDbAdminClientOptions,
  SchemaPreviewColumnAdd,
  SchemaPreviewDiff,
  SchemaPreviewIndexAdd,
  SchemaPreviewRejection,
  SchemaPreviewTableAdd,
  SessionInfo,
  SlowQueriesResponse,
  SlowQueryEntry,
  StorageSignedUrls,
  SubscriptionInfo,
  SubscriptionsPrincipal,
  SubscriptionsResponse,
  TableStat,
  TokenInfo,
  Webhook,
  WebhookDelivery,
} from "./admin.js";
export { RtDbAdminClient } from "./admin.js";
export type { StreamChangesOptions } from "./change-feed.js";
export { ChangeFeedStream } from "./change-feed.js";
export type {
  AuthState,
  ChangeBatchMeta,
  ConnectionState,
  OfflineQueueStatus,
  PresenceHandle,
  RtDbClientOptions,
  SubscribeChangesOptions,
  WebSocketLike,
} from "./client.js";
export { RtDbClient } from "./client.js";
export type { RtDbErrorCode, RtDbErrorEnvelope } from "./errors.js";
export { RtDbDeadlineError, RtDbError } from "./errors.js";
export type {
  FileMetadata,
  RtDbHttpClientOptions,
  RtDbHttpTransportOptions,
  ShareGrant,
  SignedUrl,
  TransformOpts,
  UploadInput,
  UploadResult,
} from "./http.js";
export { appendImageParams, fetchWithDeadline, RtDbHttpClient } from "./http.js";
export type { InMemoryRtDbClientOptions } from "./in_memory/index.js";
export { InMemoryAdminClient, InMemoryRtDbClient, PresenceRooms } from "./in_memory/index.js";
export { Migration } from "./migration.js";
export type {
  StepCancelScheduleResult,
  StepDeleteByQueryResult,
  StepInsertManyResult,
  StepInsertResult,
  StepPatchByQueryResult,
  StepResult,
  StepScheduleResult,
  StepStartWorkflowResult,
  StepUpsertManyResult,
  StepUpsertResult,
} from "./mutation.js";
export { awaitSignal, mutation, parseStepResults, TxnBuilder } from "./mutation.js";
export type { OptimisticProjection } from "./optimistic.js";
export { projectOptimisticUpdate } from "./optimistic.js";
export { decodeCursor, encodeCursor } from "./pagination.js";
export type {
  AggregateGroup,
  AggregateGroupBy,
  AggregateGroupsTruncated,
  AggregateHavingCmp,
  AggregateMultiGroup,
  AggregateOp,
  AggregateSpec,
  AuthedUser,
  AuthedUserKind,
  AwaitSignalSpec,
  BatchQueryOutcomeJson,
  BulkOpAccepted,
  BulkOpInfo,
  CaseWhenJson,
  Cast,
  CastFailureJson,
  ChangeFeedResponse,
  ChangeOp,
  ChangeOpKind,
  ClaimedSchedule,
  ClientMessage,
  DirectiveJson,
  DirectiveReportJson,
  DistanceMetric,
  FieldConstraintsJson,
  FieldExpectationJson,
  FieldTypeJson,
  FilterExpr,
  HybridSearchQuery,
  IndexJson,
  LookupSpecJson,
  MigrateRequestJson,
  MigrateResultJson,
  OnDeleteAction,
  Order,
  Paginate,
  PaginatedResultJson,
  PresenceMember,
  QueryJson,
  SampleChangeJson,
  ScheduleInfo,
  ScheduleWhen,
  SchemaHistoryEntry,
  SchemaHistoryEntrySummary,
  SchemaJson,
  SearchMode,
  SearchQuery,
  SearchRankMode,
  ServerMessage,
  StepJson,
  StepOutcome,
  StepRetry,
  TableJson,
  TransactionJson,
  TtlDef,
  ValueExprJson,
  VectorIndexSpec,
  VectorQuery,
  WorkflowInfo,
  WorkflowInfoFull,
  WorkflowSpec,
  WorkflowStatus,
  WorkflowStepSpec,
} from "./protocol.js";
export { PROTOCOL_VERSION } from "./protocol.js";
export type { ClientApi, RtQuery, TableApi } from "./query.js";
export { createApi, TableQuery } from "./query.js";
export { retryOnPrecondition } from "./retry.js";
export type {
  AnySchema,
  Doc,
  DocFields,
  Id,
  IndexNamesOf,
  Infer,
  Int64,
  SystemFields,
  TableNames,
  Validator,
  WithoutSystemFields,
} from "./schema.js";
export { defineSchema, defineTable, SchemaDefinition, TableDefinition, t, ve } from "./schema.js";
