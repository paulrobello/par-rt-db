import type { EnrollResult } from "./admin.js";
import { ChangeFeedStream, type StreamChangesOptions } from "./change-feed.js";
import { RtDbDeadlineError, RtDbError } from "./errors.js";
import { parseStepResults, type StepResult } from "./mutation.js";
import type {
  AuthedUser,
  BatchQueryOutcomeJson,
  BulkOpAccepted,
  BulkOpInfo,
  ChangeFeedResponse,
  ClaimedSchedule,
  FilterExpr,
  QueryJson,
  ScheduleInfo,
  ScheduleWhen,
  SchemaJson,
  TransactionJson,
  WorkflowInfo,
  WorkflowSpec,
  WorkflowStatus,
} from "./protocol.js";
import { PROTOCOL_VERSION } from "./protocol.js";
import type { RtQuery } from "./query.js";

/**
 * Shared no-auth redemption request for both the HTTP client's `enroll` and the
 * admin client's compatibility alias. The grant string itself is the
 * credential, so no Authorization header is attached and the server's public
 * `/auth/enroll` route never sees one. Envelope-aware on errors.
 */
export async function enrollRequest(
  send: <T>(url: string, init: RequestInit, read: (response: Response) => Promise<T>) => Promise<T>,
  baseUrl: string,
  grant: string,
): Promise<unknown> {
  const init: RequestInit = {
    method: "POST",
    headers: {
      "content-type": "application/json",
      // ARC-013: lets the server diagnose/reject a version mismatch instead
      // of a generic 400 from `deny_unknown_fields`.
      "X-Rtdb-Protocol": String(PROTOCOL_VERSION),
    },
    body: JSON.stringify({ grant }),
  };
  const { response, parsed } = await send(`${baseUrl}/auth/enroll`, init, async (response) => ({
    response,
    parsed: (await response.json().catch(() => null)) as unknown,
  }));
  if (!response.ok) {
    if (RtDbError.isEnvelope(parsed)) {
      throw RtDbError.fromEnvelope(parsed, response.status);
    }
    throw new RtDbError("INTERNAL", `request failed with status ${response.status}`);
  }
  if (parsed === null || typeof parsed !== "object") {
    throw new RtDbError("INTERNAL", "/auth/enroll returned 2xx with no JSON object body");
  }
  return parsed;
}

/**
 * Opt-in transport hardening shared by `RtDbHttpClient` and
 * `RtDbAdminClient`: a per-request deadline and keep-alive control. Both
 * fields default to today's behavior (no deadline, undici keep-alive).
 */
export interface RtDbHttpTransportOptions {
  /**
   * Opt-in per-request deadline in milliseconds. When set, every HTTP request
   * races against a single timer that aborts the fetch and rejects with
   * {@link RtDbDeadlineError} once the deadline fires; the timer is cleared
   * once the reply has been read. The deadline covers the response body. The
   * exception is a successful reply handed to the caller unread
   * (`exportDbStream`, `downloadBackup`), where only the headers are under it.
   * Client-originated: a deadline failure never
   * crosses the wire, and `DEADLINE_EXCEEDED` is deliberately absent from the
   * wire error corpus.
   */
  requestTimeoutMs?: number;
  /**
   * Opt-in keep-alive control: when `true`, every request carries
   * `Connection: close` (forcing a fresh connection per request, for pools
   * with dead sockets). When unset, default keep-alive behavior is unchanged.
   * Note: browsers treat `Connection` as a forbidden header and drop it; this
   * option is meaningful on undici/Node/Bun fetch.
   */
  connectionClose?: boolean;
}

/**
 * Options for configuring the `RtDbHttpClient`.
 */
export interface RtDbHttpClientOptions extends RtDbHttpTransportOptions {
  /**
   * Base URL of the Realtime Database instance.
   */
  url: string;
  /**
   * The target database name.
   */
  db: string;
  /**
   * The authorization Bearer token.
   */
  token: string;
  /**
   * Optional custom fetch implementation to override the global fetch.
   */
  fetch?: typeof fetch;
}

/** Result of an upload: the server-assigned id, content digest, and size. */
export interface UploadResult {
  id: string;
  sha256: string;
  size: number;
  contentType?: string;
}

/** Upload input accepted by {@link RtDbHttpClient.upload}: any `BodyInit`-compatible
 * value the underlying `fetch` can stream without buffering. `Blob` and
 * `ReadableStream` let a caller upload a multi-GB file without holding it in JS
 * memory (ENH-021); `Uint8Array` remains the canonical in-memory form. */
export type UploadInput = Uint8Array | Blob | ReadableStream<Uint8Array> | ArrayBuffer | string;

/** Metadata for a stored file. `creationTime` is epoch milliseconds. */
export interface FileMetadata {
  id: string;
  sha256: string;
  size: number;
  contentType?: string;
  creationTime: number;
}

/** A signed, time-limited storage URL: `url` works until `expiresAt` (epoch ms). */
export interface SignedUrl {
  url: string;
  expiresAt: number;
}

/** A grant is a bearer capability. Keep its token and URL private. */
export interface ShareGrant extends SignedUrl {
  token: string;
}

function grantSegment(token: string): string {
  if (!token || token === "." || token === "..") throw new TypeError("Invalid share token");
  return encodeURIComponent(token);
}

/** Image-transform query params appended to a storage serve URL (ENH-014). */
export interface TransformOpts {
  w?: number;
  h?: number;
  fit?: "cover" | "contain" | "scale-down";
  q?: number;
  format?: "jpeg" | "png" | "auto";
}

/** Append image-transform query params to a storage URL. Omits unset opts. */
export function appendImageParams(url: string, opts: TransformOpts): string {
  const parts: string[] = [];
  const push = (k: string, v: string | undefined) => {
    if (v !== undefined) parts.push(`${k}=${encodeURIComponent(v)}`);
  };
  push("w", opts.w?.toString());
  push("h", opts.h?.toString());
  push("fit", opts.fit);
  push("q", opts.q?.toString());
  // "auto" is the server default — omit so the URL stays minimal (rust parity).
  if (opts.format && opts.format !== "auto") push("format", opts.format);
  return parts.length ? `${url}?${parts.join("&")}` : url;
}

/**
 * Runs one `fetchImpl` call under an optional per-request deadline. With
 * `timeoutMs` undefined this is a plain passthrough (behavior unchanged).
 * With a deadline, the request races against a SINGLE timer that, when it
 * fires first, aborts the fetch via `AbortController` and rejects with
 * {@link RtDbDeadlineError} exactly once; when the fetch settles first the
 * timer is cleared. An existing `init.signal` from caller code is composed
 * (never clobbered): its aborts are forwarded to the internal controller, so
 * a caller abort still rejects the fetch with the caller's own reason while
 * the deadline remains armed. `read`, when given, runs under the same deadline
 * and its result is returned; without it the deadline ends at the headers.
 */
export async function fetchWithDeadline(
  fetchImpl: typeof fetch,
  url: string,
  init: RequestInit,
  timeoutMs: number | undefined,
): Promise<Response>;
export async function fetchWithDeadline<T>(
  fetchImpl: typeof fetch,
  url: string,
  init: RequestInit,
  timeoutMs: number | undefined,
  read: (response: Response) => Promise<T>,
): Promise<T>;
export async function fetchWithDeadline(
  fetchImpl: typeof fetch,
  url: string,
  init: RequestInit,
  timeoutMs: number | undefined,
  read?: (response: Response) => Promise<unknown>,
): Promise<unknown> {
  const run = async (sent: RequestInit) => {
    const response = await fetchImpl(url, sent);
    return read ? read(response) : response;
  };
  if (timeoutMs === undefined) {
    return run(init);
  }
  const controller = new AbortController();
  const callerSignal = init.signal;
  const forwardCallerAbort = () => controller.abort(callerSignal?.reason);
  if (callerSignal) {
    if (callerSignal.aborted) {
      forwardCallerAbort();
    } else {
      callerSignal.addEventListener("abort", forwardCallerAbort);
    }
  }
  let timer: ReturnType<typeof setTimeout> | undefined;
  const deadline = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => {
      const error = new RtDbDeadlineError(
        `request exceeded its ${timeoutMs}ms deadline`,
        timeoutMs,
      );
      // Rejected first: aborting fails a body read, whose error must not win.
      reject(error);
      controller.abort(error);
    }, timeoutMs);
  });
  try {
    return await Promise.race([run({ ...init, signal: controller.signal }), deadline]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
    callerSignal?.removeEventListener("abort", forwardCallerAbort);
  }
}

/** One-shot HTTP client for machine callers (or any Bearer token). */
export class RtDbHttpClient {
  private readonly url: string;
  private readonly db: string;
  private readonly token: string;
  private readonly fetchImpl: typeof fetch;
  private readonly requestTimeoutMs: number | undefined;
  private readonly connectionClose: boolean;

  constructor(options: RtDbHttpClientOptions) {
    this.url = options.url.replace(/\/+$/, "");
    this.db = options.db;
    this.token = options.token;
    // Bind the global: browsers require Window as fetch's receiver, and a
    // stored-unbound reference throws "Illegal invocation" when called.
    this.fetchImpl = options.fetch ?? globalThis.fetch.bind(globalThis);
    this.requestTimeoutMs = options.requestTimeoutMs;
    this.connectionClose = options.connectionClose === true;
  }

  /** Issues one request through this client's fetch under its transport
   *  options: `Connection: close` is appended when `connectionClose` is set,
   *  and the request runs under `requestTimeoutMs` via
   *  {@link fetchWithDeadline}. Every outgoing call site routes through here. */
  private doFetch<T>(
    url: string,
    init: RequestInit,
    read: (response: Response) => Promise<T>,
  ): Promise<T> {
    const headers: HeadersInit = {
      ...(init.headers as Record<string, string>),
      ...(this.connectionClose ? { Connection: "close" } : {}),
    };
    const sent = { ...init, headers };
    return fetchWithDeadline(this.fetchImpl, url, sent, this.requestTimeoutMs, read);
  }
  /**
   * Redeems a one-time enrollment grant for a machine token
   * (`POST /auth/enroll`). Public and unauthenticated: this method
   * deliberately sends no Authorization header — the grant string is the
   * credential, and the client's own token is unused, so redemption works
   * during credential-free bootstrap (pass any placeholder token when
   * constructing the client for this call). The server accepts ONLY `{grant}`
   * (`deny_unknown_fields`). An invalid/expired/revoked/used grant surfaces
   * as the standard `RtDbError` UNAUTHORIZED envelope.
   */
  async enroll(grant: string): Promise<EnrollResult> {
    return (await enrollRequest(
      (url, init, read) => this.doFetch(url, init, read),
      this.url,
      grant,
    )) as EnrollResult;
  }

  /**
   * Executes a database query.
   */
  async query<R>(query: RtQuery<R>): Promise<R> {
    const body = await this.post("/api/query", { db: this.db, query: query.json });
    return (body as { result: R }).result;
  }

  /**
   * Fan out over many queries against this client's db in one round trip
   * (`POST /api/query-batch`). Auth and owner resolution run once for the whole
   * request; each query's outcome lands in its own aligned slot. A per-query
   * execution error becomes that slot's `{ok:false,error}` (standard envelope)
   * and never throws — only a db-level auth failure (or empty `queries`) throws
   * `RtDbError`. The returned array is length-aligned with the input order.
   */
  async batchQuery(queries: QueryJson[]): Promise<BatchQueryOutcomeJson[]> {
    const body = await this.post("/api/query-batch", { db: this.db, queries });
    return (body as { results: BatchQueryOutcomeJson[] }).results;
  }

  /**
   * Executes independent transactions in one request (`POST /api/mutate-batch`);
   * each outcome lands in its own slot, in input order, and one failure does
   * not roll back the others. Each entry's `idempotencyKey` follows the same
   * rule as {@link mutate}, except that a key reused with a different
   * transaction becomes that slot's `{ok:false,error}` with code
   * `IDEMPOTENCY_MISMATCH` instead of a throw.
   */
  async mutateBatch(
    txns: Array<{ txn: TransactionJson; idempotencyKey?: string }>,
  ): Promise<
    Array<
      { ok: true; results: StepResult[] } | { ok: false; error: { code: string; message: string } }
    >
  > {
    const body = await this.post("/api/mutate-batch", {
      db: this.db,
      txns,
    });
    return (
      body as {
        results: Array<{
          ok: boolean;
          results?: unknown[];
          error?: { code: string; message: string };
        }>;
      }
    ).results.map((entry) =>
      entry.ok
        ? { ok: true, results: parseStepResults(entry.results ?? []) }
        : { ok: false, error: entry.error ?? { code: "INTERNAL", message: "mutation failed" } },
    );
  }

  /**
   * Executes one transaction (`POST /api/mutate`).
   *
   * `opts.idempotencyKey` is an idempotency key, not a display/tracking id:
   * supply the *same* value again to safely retry a mutation whose result you
   * never received instead of double-applying it. The server fingerprints the
   * transaction. While the key is live (5 minutes by default), the same key
   * with the same transaction replays the first result, and the same key with a
   * different transaction applies nothing and throws `RtDbError` with code
   * `IDEMPOTENCY_MISMATCH` (HTTP 409). Omit it for ordinary one-shot calls.
   *
   * `opts.mutId` is a deprecated alias for `opts.idempotencyKey` and remains
   * accepted for backwards compatibility; it is unrelated to the wire-only
   * `mutId` reply-correlation field used on the WS transport.
   */
  async mutate(
    txn: TransactionJson,
    opts?: {
      idempotencyKey?: string;
      /** @deprecated use `idempotencyKey`. Unrelated to the WS reply-correlation field. */
      mutId?: string;
    },
  ): Promise<StepResult[]> {
    const body = await this.post("/api/mutate", {
      db: this.db,
      txn,
      idempotencyKey: opts?.idempotencyKey ?? opts?.mutId,
    });
    return parseStepResults((body as { results: unknown[] }).results);
  }

  /** Schedules `txn` for `when`; the server validates cron expressions. Pass
   * `external` to create an external job instead: one never executed by the
   * server — an application worker claims it via `POST /api/schedule/claim`
   * (a `claimSchedules` call) and finalizes with the returned
   * `leaseGeneration` fencing token. */
  async schedule(
    txn: TransactionJson,
    when: ScheduleWhen,
    external?: boolean,
  ): Promise<{ id: string }> {
    const body = await this.post("/api/schedule", {
      db: this.db,
      when,
      txn,
      ...(external === true && { external: true }),
    });
    return { id: (body as { id: string }).id };
  }

  /** Cancels a scheduled job. Resolves `false` for an unknown/already-terminal
   * job (a no-op), `true` when a live job was cancelled. */
  async cancelSchedule(id: string): Promise<boolean> {
    const body = await this.post(`/api/schedule/${encodeURIComponent(id)}/cancel`, {
      db: this.db,
    });
    return (body as { ok: boolean }).ok;
  }

  /** Pauses a scheduled job until `resumeSchedule`. Same `ok` contract as
   * `cancelSchedule`. */
  async pauseSchedule(id: string): Promise<boolean> {
    const body = await this.post(`/api/schedule/${encodeURIComponent(id)}/pause`, {
      db: this.db,
    });
    return (body as { ok: boolean }).ok;
  }

  /** Resumes a paused scheduled job. Same `ok` contract as `cancelSchedule`. */
  async resumeSchedule(id: string): Promise<boolean> {
    const body = await this.post(`/api/schedule/${encodeURIComponent(id)}/resume`, {
      db: this.db,
    });
    return (body as { ok: boolean }).ok;
  }

  /** Atomically claims up to `opts.limit` due external jobs
   * (`POST /api/schedule/claim`): rows marked `external` at create time that
   * the server's internal scheduler never executes. Each claim assigns the
   * job's per-job monotonic `leaseGeneration` fencing token and stamps a
   * `leaseMs` (default 5min, bounded 1s–24h) lease deadline; re-claims after
   * expiry bump the token again, so a finalize from a stale holder rejects
   * `CONFLICT`. The worker executes each claimed job's `txn` itself, then
   * finalizes with {@link completeSchedule}/{@link retrySchedule}/
   * {@link failSchedule}. */
  async claimSchedules(opts?: { limit?: number; leaseMs?: number }): Promise<ClaimedSchedule[]> {
    const body = await this.post("/api/schedule/claim", {
      db: this.db,
      ...(opts?.limit !== undefined && { limit: opts.limit }),
      ...(opts?.leaseMs !== undefined && { leaseMs: opts.leaseMs }),
    });
    return (body as { jobs: ClaimedSchedule[] }).jobs;
  }

  /** Completes an externally-claimed job (`POST /api/schedule/{id}/complete`)
   * with the claim's `lease` fencing token: a one-shot is deleted (the same
   * terminal as internal one-shot success); cron/interval advance to their
   * next due instant. A stale token, or a row no longer running/external,
   * rejects with `CONFLICT`. */
  async completeSchedule(id: string, lease: number): Promise<void> {
    await this.post(`/api/schedule/${encodeURIComponent(id)}/complete`, {
      db: this.db,
      lease,
    });
  }

  /** Retries an externally-claimed job (`POST /api/schedule/{id}/retry`):
   * re-arms it at `now + opts.delayMs` (default 60s) and records
   * `opts.error` as `last_error`. Stale lease → `CONFLICT`. */
  async retrySchedule(
    id: string,
    lease: number,
    opts?: { delayMs?: number; error?: string },
  ): Promise<void> {
    await this.post(`/api/schedule/${encodeURIComponent(id)}/retry`, {
      db: this.db,
      lease,
      ...(opts?.delayMs !== undefined && { delayMs: opts.delayMs }),
      ...(opts?.error !== undefined && { error: opts.error }),
    });
  }

  /** Fails an externally-claimed job terminally
   * (`POST /api/schedule/{id}/fail`): the job moves to `error` status with
   * `error` recorded as `last_error`. Stale lease → `CONFLICT`. */
  async failSchedule(id: string, lease: number, error: string): Promise<void> {
    await this.post(`/api/schedule/${encodeURIComponent(id)}/fail`, {
      db: this.db,
      lease,
      error,
    });
  }

  /** Starts a background bulk delete (ARC-005): `filter` (the same DSL
   * `FilterExpr` a deleteByQuery step takes) is frozen at submit — ids are
   * snapshotted by a read-only serialized turn, and an over-cap match rejects
   * `BAD_REQUEST` ("narrow the filter"). The delete then progresses chunk by
   * chunk through the committer queue, so interactive writes interleave
   * between chunk turns. Poll progress with {@link bulkStatus} using the
   * returned `opId`. */
  async bulkDelete(db: string, table: string, filter: FilterExpr): Promise<BulkOpAccepted> {
    const body = await this.post("/api/bulk/delete", { db, table, filter });
    return body as BulkOpAccepted;
  }

  /** Polls a bulk op started with {@link bulkDelete}
   * (`GET /api/bulk/{id}?db=`). `error` is present ONLY when `state` is
   * `"failed"`. */
  async bulkStatus(db: string, id: string): Promise<BulkOpInfo> {
    const path = `/api/bulk/${encodeURIComponent(id)}?db=${encodeURIComponent(db)}`;
    return (await this.get(path, this.token)) as BulkOpInfo;
  }

  /**
   * Lists all workflows/tasks scheduled on the server.
   */
  async listSchedules(): Promise<ScheduleInfo[]> {
    const body = await this.post("/api/schedules", { db: this.db });
    return (body as { schedules: ScheduleInfo[] }).schedules;
  }

  /** Starts a durable workflow run from `spec` (FM-29). The HTTP route returns
   * only the new run's `{id}` — fetch the full row via the admin get route or
   * the WS client's `startWorkflow`, which resolves the whole `WorkflowInfo`. */
  async startWorkflow(spec: WorkflowSpec): Promise<{ id: string }> {
    const body = await this.post("/api/workflows", { db: this.db, spec });
    return { id: (body as { id: string }).id };
  }

  /** Cancels a pending/running workflow by id (FM-29). Resolves `false` for an
   * unknown/terminal run (a no-op), `true` when a live run was cancelled. */
  async cancelWorkflow(id: string): Promise<boolean> {
    const body = await this.post(`/api/workflows/${encodeURIComponent(id)}/cancel`, {
      db: this.db,
    });
    return (body as { cancelled: boolean }).cancelled;
  }

  /** Delivers an out-of-band signal to a waiting run's `awaitSignal` step
   * (latest-wins payload). Resolves `true` on delivery; typed failures reject
   * via the standard error envelope — unknown id (`NOT_FOUND`), not waiting /
   * name mismatch (`CONFLICT`). */
  async signalWorkflow(id: string, name: string, payload?: unknown): Promise<boolean> {
    const body = await this.post(`/api/workflows/${encodeURIComponent(id)}/signal`, {
      db: this.db,
      name,
      ...(payload === undefined ? {} : { payload }),
    });
    return (body as { delivered: boolean }).delivered;
  }

  /** Lists workflow runs, newest first, optionally filtered by `status` (FM-29). */
  async listWorkflows(status?: WorkflowStatus): Promise<WorkflowInfo[]> {
    const body = await this.post("/api/workflows/list", {
      db: this.db,
      ...(status === undefined ? {} : { status }),
    });
    return (body as { workflows: WorkflowInfo[] }).workflows;
  }

  /** Reads one page of the resumable per-db change feed
   * (`GET /api/db/{db}/changes`): every committed document op with
   * `seq > opts.since` (omitted = from the oldest retained op, which never
   * expires), oldest first, with post-images. Machine
   * tokens only — a session token is rejected `FORBIDDEN`. `opts.table`
   * filters to one table (`nextSeq`/`head` stay global); `opts.limit` is the
   * page size (server default 500, clamped to 1000). Resume by passing the
   * returned `nextSeq` as the next `since`; loop `while (nextSeq < head)`. A
   * cursor older than retention or ahead of the log rejects with
   * `CURSOR_EXPIRED` (410) — resync by requesting with no `since` and keeping
   * that page's `head` and `logId`, re-reading the mirrored data, then resuming
   * from `since: head`. Never assume an empty page. */
  async listChanges(opts?: {
    since?: number;
    table?: string;
    limit?: number;
  }): Promise<ChangeFeedResponse> {
    const params = new URLSearchParams();
    if (opts?.since !== undefined) params.set("since", String(opts.since));
    if (opts?.table !== undefined) params.set("table", opts.table);
    if (opts?.limit !== undefined) params.set("limit", String(opts.limit));
    const query = params.toString();
    const path = `/api/db/${encodeURIComponent(this.db)}/changes${query ? `?${query}` : ""}`;
    return (await this.get(path, this.token)) as ChangeFeedResponse;
  }

  /**
   * Opens an auto-resuming iterator over the change feed (machine tokens
   * only). Yields each committed op one by one, advancing the resume cursor
   * ({@link ChangeFeedStream.cursor}) to the last yielded op's `seq`; a
   * failed poll retries from that cursor on a jittered exponential backoff,
   * and an empty page waits `pollIntervalMs` before polling again. `since`
   * (omitted = oldest retained op) is the starting cursor — pass the value persisted by a
   * previous run to resume after a restart. Stop by breaking out of the
   * `for await`, aborting `signal`, or calling `.stop()`; `CURSOR_EXPIRED`
   * and a mid-stream `logId` change are terminal, mirroring
   * `rtdb changes --follow`.
   */
  streamChanges(opts?: StreamChangesOptions): ChangeFeedStream {
    return new ChangeFeedStream(
      (since) => this.listChanges({ ...opts, ...(since === undefined ? {} : { since }) }),
      opts,
    );
  }

  /**
   * Validate an arbitrary player-supplied session/machine token via
   * `GET /auth/validate`, returning the authed user. Unlike the client's own
   * configured token, the token to validate is passed as an argument and may
   * be either a session or a machine token. An invalid/expired token surfaces
   * as the standard `RtDbError` auth envelope.
   *
   * An empty (or whitespace-only) token is rejected locally, BEFORE any fetch:
   * fetch/undici trims a `"Bearer "` header's value to `"Bearer"`, the server's
   * prefix check then fails, and the request would fall back to ambient
   * `rtdb_session` cookie identity — validating an unintended session. The
   * caller asked to validate an explicit credential; there is no honest wire
   * form for an empty one (mirrors the go client's AuthValidate guard).
   */
  async validateSessionToken(token: string): Promise<AuthedUser> {
    if (token.trim().length === 0) {
      throw new RtDbError("BAD_REQUEST", "auth validate requires a non-empty token");
    }
    const body = await this.get("/auth/validate", token);
    return (body as { user: AuthedUser }).user;
  }

  /**
   * Resolve the principal the client is authenticated as, via `GET /auth/me`
   * with the client's own bearer. Session-only — unlike `validateSessionToken`,
   * which validates an arbitrary token passed as an argument. Machine tokens are
   * rejected by the server (401) and surface as the standard `RtDbError` envelope.
   */
  async authMe(): Promise<AuthedUser> {
    const body = await this.get("/auth/me", this.token);
    return (body as { user: AuthedUser }).user;
  }

  /** Upload a streaming-capable body (ENH-021); the db is this client's db
   *  (injected into the path). The input is forwarded to `fetch` verbatim so a
   *  `Blob`/`ReadableStream` streams without buffering in JS memory. */
  async upload(body: UploadInput, contentType?: string): Promise<UploadResult> {
    if (
      !(body instanceof Uint8Array) &&
      typeof Blob !== "undefined" &&
      !(body instanceof Blob) &&
      typeof ReadableStream !== "undefined" &&
      !(body instanceof ReadableStream) &&
      !(body instanceof ArrayBuffer) &&
      typeof body !== "string"
    ) {
      throw new RtDbError(
        "BAD_REQUEST",
        "upload body must be Uint8Array, Blob, ReadableStream, ArrayBuffer, or string",
      );
    }
    const headers: Record<string, string> = {
      Authorization: `Bearer ${this.token}`,
      // ARC-013: lets the server diagnose/reject a version mismatch instead
      // of a generic 400 from `deny_unknown_fields`.
      "X-Rtdb-Protocol": String(PROTOCOL_VERSION),
    };
    if (contentType) {
      headers["content-type"] = contentType;
    }
    const path = `/api/storage/${encodeURIComponent(this.db)}`;
    const init: RequestInit = { method: "POST", headers, body: body as BodyInit };
    return (await this.doFetch(`${this.url}${path}`, init, (r) =>
      this.parse(r, path),
    )) as UploadResult;
  }

  /** Read the pushed schema using the database credential. */
  async fetchSchema(): Promise<SchemaJson> {
    return (await this.get(
      `/api/db/${encodeURIComponent(this.db)}/schema`,
      this.token,
    )) as SchemaJson;
  }

  /** Issue a time-limited grant for a single document and optional blob. */
  async mintShareGrant(options: {
    table: string;
    id: string;
    blobId?: string;
    ttlSeconds?: number;
  }): Promise<ShareGrant> {
    return (await this.post(
      `/api/db/${encodeURIComponent(this.db)}/share-grants`,
      options,
    )) as ShareGrant;
  }

  /** Revoke a grant in the configured database. */
  async revokeShareGrant(token: string): Promise<void> {
    await this.doFetch(
      `${this.url}/api/db/${encodeURIComponent(this.db)}/share-grants/${grantSegment(token)}`,
      {
        method: "DELETE",
        headers: {
          Authorization: `Bearer ${this.token}`,
          "X-Rtdb-Protocol": String(PROTOCOL_VERSION),
        },
      },
      (r) => this.requireOk(r),
    );
  }

  /** Read the granted document without sending the machine credential. */
  async readShare(token: string): Promise<Record<string, unknown>> {
    return (await this.publicShare(token, "")) as Record<string, unknown>;
  }

  /** Sign the blob bound to a grant. */
  async getShareSignedUrl(token: string, ttlSeconds?: number): Promise<SignedUrl> {
    const query = ttlSeconds === undefined ? "" : `?ttlSeconds=${ttlSeconds}`;
    return (await this.publicShare(token, `/signed-url${query}`)) as SignedUrl;
  }

  private async publicShare(token: string, suffix: string): Promise<unknown> {
    return this.doFetch(
      `${this.url}/share/${grantSegment(token)}${suffix}`,
      { method: "GET", credentials: "omit" },
      (r) => this.parse(r, "/share/{token}"),
    );
  }

  /**
   * Deletes a stored file by its unique identifier.
   */
  async deleteFile(id: string): Promise<void> {
    await this.doFetch(
      `${this.url}/api/storage/${encodeURIComponent(this.db)}/${encodeURIComponent(id)}`,
      {
        method: "DELETE",
        headers: {
          Authorization: `Bearer ${this.token}`,
          // ARC-013: lets the server diagnose/reject a version mismatch instead
          // of a generic 400 from `deny_unknown_fields`.
          "X-Rtdb-Protocol": String(PROTOCOL_VERSION),
        },
      },
      (r) => this.requireOk(r),
    );
  }

  /**
   * Retrieves metadata for a stored file.
   */
  async getFileMetadata(id: string): Promise<FileMetadata> {
    const body = await this.get(
      `/api/storage/${encodeURIComponent(this.db)}/${encodeURIComponent(id)}/metadata`,
      this.token,
    );
    return body as FileMetadata;
  }

  /**
   * Lists stored files, newest first. `limit` (1..=1000, default 1000) and
   * `offset` (>= 0, default 0) page the result; the server 400s on out-of-range values.
   */
  async listFiles(opts?: { limit?: number; offset?: number }): Promise<FileMetadata[]> {
    const params = new URLSearchParams();
    if (opts?.limit !== undefined) params.set("limit", String(opts.limit));
    if (opts?.offset !== undefined) params.set("offset", String(opts.offset));
    const qs = params.toString();
    const body = await this.get(
      `/api/storage/${encodeURIComponent(this.db)}${qs ? `?${qs}` : ""}`,
      this.token,
    );
    return (body as { files: FileMetadata[] }).files;
  }

  /** Mint a signed, time-limited URL for `id` via the server (GET mint endpoint). */
  async getSignedUrl(id: string, ttlSeconds?: number): Promise<SignedUrl> {
    let path = `/api/storage/${encodeURIComponent(this.db)}/${encodeURIComponent(id)}/signed-url`;
    if (ttlSeconds !== undefined) {
      path += `?ttlSeconds=${ttlSeconds}`;
    }
    return (await this.get(path, this.token)) as SignedUrl;
  }

  /** The public serve URL for `id` — no fetch, the browser consumes it. */
  getUrl(id: string): string {
    return `${this.url}/storage/${encodeURIComponent(id)}`;
  }

  /** The public serve URL for `id` with image-transform params applied. */
  transformUrl(id: string, opts: TransformOpts): string {
    return appendImageParams(this.getUrl(id), opts);
  }

  private async post(path: string, payload: unknown): Promise<unknown> {
    const init: RequestInit = {
      method: "POST",
      headers: {
        "content-type": "application/json",
        Authorization: `Bearer ${this.token}`,
        // ARC-013: lets the server diagnose/reject a version mismatch instead
        // of a generic 400 from `deny_unknown_fields`.
        "X-Rtdb-Protocol": String(PROTOCOL_VERSION),
      },
      body: JSON.stringify(payload),
    };
    return this.doFetch(`${this.url}${path}`, init, (r) => this.parse(r, path));
  }

  private async get(path: string, bearer: string): Promise<unknown> {
    const init: RequestInit = {
      method: "GET",
      headers: {
        Authorization: `Bearer ${bearer}`,
        // ARC-013: lets the server diagnose/reject a version mismatch instead
        // of a generic 400 from `deny_unknown_fields`.
        "X-Rtdb-Protocol": String(PROTOCOL_VERSION),
      },
    };
    return this.doFetch(`${this.url}${path}`, init, (r) => this.parse(r, path));
  }

  /** Throws on a non-2xx `response` (envelope-aware); resolves nothing on success. */
  private async requireOk(response: Response): Promise<void> {
    if (response.ok) {
      return;
    }
    const parsed: unknown = await response.json().catch(() => null);
    if (RtDbError.isEnvelope(parsed)) {
      throw RtDbError.fromEnvelope(parsed, response.status);
    }
    throw new RtDbError("INTERNAL", `request failed with status ${response.status}`);
  }

  /** Parses `response.json()`, throwing an envelope-aware error on non-2xx. */
  private async parse(response: Response, path: string): Promise<unknown> {
    const parsed: unknown = await response.json().catch(() => null);
    if (!response.ok) {
      if (RtDbError.isEnvelope(parsed)) {
        throw RtDbError.fromEnvelope(parsed, response.status);
      }
      throw new RtDbError("INTERNAL", `request failed with status ${response.status}`);
    }
    // A 2xx must carry a JSON object body. Returning null here (empty body,
    // HTML gateway page, invalid JSON) TypeErrors downstream when callers
    // destructure `.result` and friends instead of surfacing an RtDbError.
    if (parsed === null || typeof parsed !== "object") {
      throw new RtDbError("INTERNAL", `${path} returned 2xx with no JSON object body`);
    }
    return parsed;
  }
}
