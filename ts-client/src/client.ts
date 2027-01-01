import type {
  ChangeBatchMeta,
  ChangeFeedSub,
  SubscribeChangesOptions,
} from "./client-change-feed.js";
import { iterateChanges, onFeedFrame, sendFeedSubscribe } from "./client-change-feed.js";
import {
  AUTH_TIMEOUT_MS,
  CLOSE_APP_DROP,
  DEFAULT_AUTH_UNREACHABLE_AFTER,
  DEFAULT_BACKOFF,
  DEFAULT_HEARTBEAT_MS,
  frameSizeError,
  httpToWs,
  isolate,
  isThenable,
  REPLAY_BURST,
  REPLAY_WINDOW_MS,
  STABLE_SESSION_MS,
  wsToHttp,
} from "./client-transport.js";
import { RtDbError, type RtDbErrorCode } from "./errors.js";
import type { TransformOpts, UploadInput } from "./http.js";
import { RtDbHttpClient } from "./http.js";
import { parseStepResults, type StepResult } from "./mutation.js";
import type {
  OfflineQueueStatus,
  QueuedMutate,
  QueuedSchedule,
  QueuedWorkflow,
  ScheduleMsg,
  WorkflowMsg,
} from "./offline_queue.js";
import {
  DEFAULT_OFFLINE_QUEUE_TTL_MS,
  mintOfflineKey,
  offlineQueueStatus,
  pruneOfflineQueue,
} from "./offline_queue.js";
import { projectOptimisticUpdate } from "./optimistic.js";
import type {
  AuthedUser,
  ChangeOp,
  ClientMessage,
  PresenceMember,
  QueryJson,
  ScheduleInfo,
  ScheduleWhen,
  ServerMessage,
  TransactionJson,
  WorkflowInfo,
  WorkflowSpec,
  WorkflowStatus,
} from "./protocol.js";
import { PROTOCOL_VERSION } from "./protocol.js";
import type { RtQuery } from "./query.js";

export type { ChangeBatchMeta, SubscribeChangesOptions } from "./client-change-feed.js";
export type { OfflineQueueStatus } from "./offline_queue.js";

/**
 * Minimal surface of a WebSocket the client depends on (browser/Node/bun compatible).
 */
export interface WebSocketLike {
  /**
   * Sends data over the WebSocket connection.
   */
  send(data: string): void;
  /**
   * Closes the WebSocket connection.
   */
  close(code?: number, reason?: string): void;
  /**
   * Callback invoked when the WebSocket connection is successfully opened.
   */
  onopen: (() => void) | null;
  /**
   * Callback invoked when a message is received from the WebSocket.
   */
  onmessage: ((ev: { data: unknown }) => void) | null;
  /**
   * Callback invoked when the WebSocket connection is closed.
   */
  onclose: ((ev: { code: number; reason: string }) => void) | null;
  /**
   * Callback invoked when an error occurs on the WebSocket.
   */
  onerror: (() => void) | null;
}

/**
 * State representation of the WebSocket connection lifecycle.
 */
export type ConnectionState = "idle" | "connecting" | "connected" | "reconnecting" | "closed";
/**
 * `"unreachable"`: the auth endpoint could not be reached — the socket kept
 * closing before the auth handshake settled (neither `authOk` nor a
 * credential rejection) for `authUnreachableAfterAttempts` consecutive
 * attempts. An attempt that runs out its deadline, even while `getToken` is
 * still pending, counts too. An `authErr` with a code other than `UNAUTHORIZED`/`FORBIDDEN`
 * (rate limit, unknown database, ...) counts as such an attempt. The
 * client keeps retrying in the background (the outage or the origin
 * misconfiguration may heal), but apps can now render "sign-in unavailable"
 * instead of an eternal "authenticating" spinner. An `authOk`, a credential
 * rejection (`4401`, or `authErr` `UNAUTHORIZED`/`FORBIDDEN`), or a fresh
 * `connect()`/`setToken()` clears it.
 */
export type AuthState = "unauthenticated" | "authenticating" | "authenticated" | "unreachable";

/**
 * Options for configuring the `RtDbClient`.
 */
export interface RtDbClientOptions {
  /**
   * Base URL of the Realtime Database instance.
   */
  url: string;
  /**
   * The target database name.
   */
  db: string;
  /**
   * Callback to fetch the authorization token dynamically for token mode.
   * The 15 s handshake deadline covers this callback and the handshake that
   * follows: an attempt that exceeds it is retried with backoff, `getToken` is
   * called again, and the late result is ignored. An interactive prompt that
   * can outlast the deadline must be completed before `connect()`.
   */
  getToken?: () => string | null | Promise<string | null>;
  /**
   * Factory function to instantiate custom WebSocket instances.
   */
  webSocketFactory?: (url: string) => WebSocketLike;
  backoff?: { baseMs: number; maxMs: number };
  heartbeatMs?: number;
  /**
   * After this many consecutive socket closes during the auth handshake
   * (never reached `authOk` or a credential rejection; a non-credential
   * `authErr` counts), `authState` becomes `"unreachable"`
   * (the client keeps reconnecting — the state is a signal, not a stop).
   * Bounds the blind spot of a cookie-mode app served from a non-allowlisted
   * origin: the WS upgrade is 403'd, which the browser surfaces only as close
   * 1006, indistinguishable from an outage without this counter. Default 5;
   * 0 disables the signal (pre-fix behavior).
   */
  authUnreachableAfterAttempts?: number;
  /**
   * Injectable clock function (returning epoch milliseconds) for deterministic client timing.
   */
  now?: () => number;
  /**
   * Injectable random number generator returning a float in [0, 1) for ID minting.
   */
  random?: () => number;
  /**
   * Injectable setTimeout implementation override.
   */
  setTimeoutImpl?: (fn: () => void, ms: number) => ReturnType<typeof setTimeout>;
  /**
   * Injectable clearTimeout implementation override.
   */
  clearTimeoutImpl?: (handle: ReturnType<typeof setTimeout>) => void;
  /**
   * When true, a locally-submitted mutation's projected effect is overlaid on
   * each active subscription's last result (via `onUpdate`) before the
   * authoritative server update arrives, then replaced by the server value on
   * the next `queryUpdate`. A `mutateOk` that no `queryUpdate` preceded
   * reverts it (a replayed key or a write without effect pushes nothing). Off by default; the subscribe/mutate contract is
   * unchanged when disabled.
   */
  optimisticUpdates?: boolean;
  /**
   * Opt-in offline mutation queue (default off). When enabled, a `mutate()`
   * call made while the client cannot dispatch (not authenticated, or the
   * socket is down) is queued instead of riding the ordinary pre-auth buffer,
   * and an in-flight mutation whose connection drops before it was
   * acknowledged is re-queued for replay instead of rejecting. On the next
   * successful handshake, queued mutations replay in their original call
   * order, each carrying its ORIGINAL idempotency key (one is minted
   * automatically when the caller supplied none) so the server's dedup table
   * prevents double-applies. The `mutate()` promise stays pending while
   * queued and resolves with the replayed commit's step results; it rejects
   * only when the entry expires from the queue, the client is `close()`d,
   * `setToken()` resets the credential, or the server rejects it. Server-side `mutateErr` rejections
   * are never re-queued — the server already evaluated and refused them.
   * Expiry is lazy: entries older than `offlineQueueTtlMs` are pruned (and
   * their promises rejected) at the next enqueue, `getOfflineQueueStatus()`
   * read, or reconnect — no background timer.
   */
  offlineQueue?: boolean;
  /**
   * TTL (ms) for offline-queued mutations. Default 300_000 (5 minutes),
   * matching the server's default idempotency-key dedup TTL
   * (`RTDB_IDEMPOTENCY_TTL_MS`): an entry is never replayed after the server
   * would have forgotten its key, so a late replay could double-apply.
   * Requires `offlineQueue`.
   */
  offlineQueueTtlMs?: number;
}

interface Subscription {
  queryId: string;
  query: QueryJson;
  key: string;
  listeners: Set<(value: unknown) => void>;
  last?: unknown;
  hasValue: boolean;
  /** The last authoritative server value — the base an optimistic overlay reverts to. */
  serverLast?: unknown;
  /** True while `last` includes an unconfirmed optimistic overlay. */
  optimistic: boolean;
  errorListeners: Set<(err: RtDbError) => void>;
  /** Consecutive transient `subscribeErr`s, for the retry backoff. */
  retries: number;
  retryTimer: ReturnType<typeof setTimeout> | null;
}

/**
 * One `presence()` join. Calling it stops listening without leaving the room.
 * Once the room has been left altogether it does nothing.
 */
export interface PresenceHandle {
  (): void;
  /**
   * Stops listening and releases this join only, once, so calling it again
   * never releases another caller's. The room is left with its last join.
   */
  leave(): void;
}

/** Reactive WebSocket client: one connection, serialized subscriptions, correlated mutations. */
export class RtDbClient {
  private readonly options: RtDbClientOptions;
  private readonly factory: (url: string) => WebSocketLike;
  private readonly now: () => number;
  private readonly random: () => number;
  private readonly setTimeoutImpl: (fn: () => void, ms: number) => ReturnType<typeof setTimeout>;
  private readonly clearTimeoutImpl: (handle: ReturnType<typeof setTimeout>) => void;
  private readonly backoff: { baseMs: number; maxMs: number };
  private readonly heartbeatMs: number;
  private readonly authUnreachableAfter: number;
  /** Consecutive socket closes before the auth handshake ever completed. */
  private preAuthFailures = 0;

  private socket: WebSocketLike | null = null;
  private connState: ConnectionState = "idle";
  private authState: AuthState = "unauthenticated";
  private user: AuthedUser | null = null;
  private token: string | null = null;
  private hasToken = false;

  private readonly subsByKey = new Map<string, Subscription>();
  private readonly subsById = new Map<string, Subscription>();
  private readonly pendingMutates = new Map<string, QueuedMutate>();
  private readonly unsentMutates: QueuedMutate[] = [];
  private readonly pendingSchedules = new Map<string, QueuedSchedule>();
  private readonly unsentSchedules: QueuedSchedule[] = [];
  private readonly pendingWorkflows = new Map<string, QueuedWorkflow>();
  private readonly unsentWorkflows: QueuedWorkflow[] = [];
  private readonly authListeners = new Set<(state: AuthState, user: AuthedUser | null) => void>();
  private readonly connListeners = new Set<(state: ConnectionState) => void>();
  /** Per-room presence callbacks. Inbound `presenceSnapshot` fans out to the
   * registered set for `msg.room`, mirroring how `subsById` routes `queryUpdate`
   * to per-`queryId` handlers. `leavePresence` drops the whole set (the server
   * stops sending snapshots for that room once the connection has left). */
  private readonly presenceListeners = new Map<
    string,
    Holders<(members: PresenceMember[]) => void>
  >();
  /** Joined rooms + their last state, so `flushOnAuth` can re-send every join
   * after a reconnect/authOk — mirroring how `subsByKey` re-sends `subscribe`
   * frames. A `leavePresence` removes the entry; an `updatePresence` updates
   * the cached state so a reconnect re-joins with the latest, not the original. */
  private readonly joinedRooms = new Map<string, unknown>();
  /** Monotonic time at which the cached state of a joined room runs out. */
  private readonly presenceExpiry = new Map<string, number>();
  private readonly monotonicNow: () => number;
  private readonly presenceErrorListeners = new Map<string, Holders<(err: RtDbError) => void>>();
  /** Rooms this session has had a snapshot for, so their join is known good. */
  private readonly confirmedRooms = new Set<string>();
  /** Rooms with a `presenceErr` before any snapshot, which may have refused the
   * join or only a frame behind it: kept, not replayed, and joined afresh. */
  private readonly refusedRooms = new Set<string>();
  /** How often each room's joins have been discarded. */
  private readonly roomDrops = new Map<string, number>();
  /** Per-room count of outstanding `presence()` join interests. `leavePresence`
   *  only tears the room down (wire frame + `joinedRooms`/listener clear) when
   *  the LAST listener detaches, so two `usePresence(room)` hooks sharing a room
   *  don't kill it for each other on the first unmount. The wire JOIN itself is
   *  already idempotent server-side (one membership per conn+room). */
  private readonly presenceRefcounts = new Map<string, number>();
  /** Per-room fold state for v3 `presenceDelta` frames: the last-known full
   * member list plus the room's last-applied `seq` (`null` until the first
   * delta after a snapshot — a snapshot carries no seq, so the
   * snapshot→first-delta transition can land on any seq). A delta is folded
   * into `members` here and the folded LIST is what listeners receive; the
   * delta frame itself never leaves this class. Reset on snapshot, on
   * leave/error, on disconnect, and on a detected `seq` gap (which re-joins
   * to force a fresh snapshot). */
  private readonly presenceFold = new Map<
    string,
    { members: PresenceMember[]; lastSeq: number | null }
  >();
  /** Active change-feed subscriptions by feedId. `since`/`feedEpoch` advance as
   * batches are processed, so a reconnect resumes from the last processed seq. */
  private readonly changeFeeds = new Map<string, ChangeFeedSub>();
  /** mutId → subscriptions whose last result this mutation optimistically overlaid. */
  private readonly optimisticOverlays = new Map<string, Set<Subscription>>();
  private readonly optimistic: boolean;
  /** Opt-in offline mutation queue. Invariant: every entry carries an
   * idempotency key (caller-supplied or client-minted) so a replay can never
   * double-apply against the server's dedup table. */
  private readonly offlineQueue: QueuedMutate[] = [];
  private readonly offline: boolean;
  private readonly offlineTtlMs: number;

  private counter = 0;
  /**
   * Bumps on every socket (re)open and every teardown. Async token resolutions
   * and reconnect-timer callbacks capture the generation they were scheduled in
   * and abort if it has advanced — this is what stops a stale reconnect or a
   * late `getToken` promise from opening a duplicate socket.
   */
  private generation = 0;
  private reconnectAttempt = 0;
  /** When the current session reached `authOk`. */
  private authedAt = 0;
  private stopped = false;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private heartbeatTimer: ReturnType<typeof setTimeout> | null = null;
  private lastPongAt = 0;
  /** Frames waiting for the rate window: the post-auth replay, or live frames
   * once the window filled, plus everything asked for behind them; `null` once
   * drained. */
  private replay: Array<() => void> | null = null;
  private draining = false;
  private replayTimer: ReturnType<typeof setTimeout> | null = null;
  /** Send times on this socket within the last `REPLAY_WINDOW_MS`. */
  private sentAt: number[] = [];
  /** The `presenceState` frame waiting per room, which a newer one replaces. */
  private readonly waitingPresence = new Map<string, { frame: ClientMessage }>();
  /** Deadline for the current attempt, `getToken` included, to reach `authOk`. */
  private authTimer: ReturnType<typeof setTimeout> | null = null;
  /** Generation of the attempt `authTimer` still bounds; an injected clear may
   * not stop the callback. */
  private authAttempt: number | null = null;
  /**
   * SEC-001 phase 2: true when no `getToken` was supplied — the browser's
   * HttpOnly session cookie authenticates the WS upgrade, so the client dials
   * with a tokenless `Auth` instead of landing idle. Exposed (readonly) so the
   * React provider can branch: in cookie mode it never touches `localStorage`
   * and re-dials via `setToken(null)` after sign-in/sign-out (SEC-002).
   */
  readonly cookieMode: boolean;

  /** The database this client authenticates and queries against (RT-173:
   * `signInAnonymous` must post it to `/auth/anonymous`). */
  get db(): string {
    return this.options.db;
  }

  constructor(options: RtDbClientOptions) {
    this.options = options;
    this.cookieMode = options.getToken === undefined;
    this.factory =
      options.webSocketFactory ?? ((url) => new WebSocket(url) as unknown as WebSocketLike);
    this.now = options.now ?? (() => Date.now());
    this.monotonicNow = options.now ?? (() => performance.now());
    this.random = options.random ?? Math.random;
    this.setTimeoutImpl = options.setTimeoutImpl ?? ((fn, ms) => setTimeout(fn, ms));
    this.clearTimeoutImpl = options.clearTimeoutImpl ?? ((h) => clearTimeout(h));
    this.backoff = options.backoff ?? DEFAULT_BACKOFF;
    this.heartbeatMs = options.heartbeatMs ?? DEFAULT_HEARTBEAT_MS;
    this.authUnreachableAfter =
      options.authUnreachableAfterAttempts ?? DEFAULT_AUTH_UNREACHABLE_AFTER;
    this.optimistic = options.optimisticUpdates ?? false;
    this.offline = options.offlineQueue ?? false;
    this.offlineTtlMs = options.offlineQueueTtlMs ?? DEFAULT_OFFLINE_QUEUE_TTL_MS;
  }

  /**
   * Opens the WebSocket connection and begins the auth handshake. Safe to
   * call when already connecting or connected — it is a no-op in those
   * states. Clears any prior `"unreachable"` auth signal so the next
   * `authUnreachableAfterAttempts` closes are needed to re-signal it.
   */
  connect(): void {
    this.stopped = false;
    if (this.connState === "connecting" || this.connState === "connected") {
      return;
    }
    // An explicit connect() is a fresh attempt (e.g. the user hit retry after
    // "unreachable") — clear the pre-auth failure count and the surfaced
    // signal so the next N closes are needed to re-signal.
    this.preAuthFailures = 0;
    if (this.authState === "unreachable") {
      this.setAuthState("authenticating");
    }
    this.openSocket();
  }

  /**
   * Closes the connection and stops reconnecting. Rejects every in-flight
   * mutation, scheduled-txn call, and workflow call — and every offline-queued
   * mutation (a torn-down client can never replay them) — and reverts any
   * unresolved optimistic subscription overlay back to its last
   * server-confirmed value. Call `connect()` to reopen.
   */
  close(): void {
    this.stopped = true;
    this.reconnectAttempt = 0;
    this.generation++;
    this.clearTimers();
    this.detachSocket(1000, "client closed");
    this.setConnState("closed");
    this.setAuthState("unauthenticated");
    this.rejectAllMutates("client is closed");
    this.rejectAllSchedules("client is closed");
    this.rejectAllWorkflows("client is closed");
    for (const [feedId, feed] of this.changeFeeds) {
      if (feed.onClose) {
        this.changeFeeds.delete(feedId);
        feed.onClose();
      }
    }
    // Drop any remaining overlay (no notify — the client is closing). The state
    // is reset to the last authoritative value.
    this.optimisticOverlays.clear();
    for (const sub of this.subsByKey.values()) {
      if (sub.optimistic && sub.serverLast !== undefined) {
        sub.optimistic = false;
        sub.last = sub.serverLast;
      }
    }
  }

  /**
   * Sets (or clears, with `null`) the bearer token used for the WS
   * handshake and re-dials the connection under the new credential.
   * Rejects any in-flight mutation, scheduled-txn call, or workflow call —
   * they were authorized under the old credential and must be retried.
   * Cookie-mode apps call this with `null` after sign-in/sign-out to
   * trigger a re-dial without touching `localStorage`.
   */
  setToken(token: string | null): void {
    this.token = token;
    this.hasToken = true;
    if (this.stopped) {
      this.forgetValues();
      return;
    }
    // A fresh credential invalidates every in-flight mutation and any pending
    // reconnect; `openSocket` tears down the old socket without a reconnect.
    this.rejectAllMutates("connection reset for re-authentication");
    this.rejectAllSchedules("connection reset for re-authentication");
    this.rejectAllWorkflows("connection reset for re-authentication");
    this.forgetValues();
    this.reconnectAttempt = 0;
    this.preAuthFailures = 0;
    this.setAuthState("authenticating");
    this.openSocket();
  }

  /** Returns the current auth state (`"unauthenticated"` |
   * `"authenticating"` | `"authenticated"` | `"unreachable"`). */
  getAuthState(): AuthState {
    return this.authState;
  }

  /** Returns the authenticated principal, or `null` when not authenticated. */
  getUser(): AuthedUser | null {
    return this.user;
  }

  /**
   * Registers a callback fired on every auth state or user change. Returns
   * an unsubscribe function.
   */
  onAuthChange(cb: (state: AuthState, user: AuthedUser | null) => void): () => void {
    this.authListeners.add(cb);
    return () => this.authListeners.delete(cb);
  }

  /** Returns the current WebSocket connection state. */
  getConnectionState(): ConnectionState {
    return this.connState;
  }

  /**
   * Registers a callback fired on every connection state change. Returns
   * an unsubscribe function.
   */
  onConnectionChange(cb: (state: ConnectionState) => void): () => void {
    this.connListeners.add(cb);
    return () => this.connListeners.delete(cb);
  }

  /**
   * Snapshot of the opt-in offline mutation queue: how many mutations are
   * queued for replay and the age (ms, on the client's injectable clock) of
   * the oldest entry, or `null` when the queue is empty. Depth drops to 0 as
   * a reconnect replays the queue. Reading the status is itself a prune
   * point: entries older than `offlineQueueTtlMs` are rejected (and removed)
   * by this call, so polling the getter surfaces expiry without any
   * background timer.
   */
  getOfflineQueueStatus(): OfflineQueueStatus {
    this.pruneOfflineQueue();
    return offlineQueueStatus(this.offlineQueue, () => this.now());
  }

  /**
   * Subscribes to a live query: `onUpdate` fires with the current result
   * immediately (once known) and again on every server-pushed change.
   * Deduplicates identical queries under one server subscription. Returns
   * an unsubscribe function; the server subscription is torn down once its
   * last listener unsubscribes.
   *
   * A `subscribeErr` with code `RATE_LIMITED`, `INTERNAL` or `OVERLOADED` is
   * retried with the reconnect backoff. Any other code ends the subscription: `onError`
   * receives it, and a later `subscribe` of the query asks the server again.
   */
  subscribe<R>(
    query: RtQuery<R>,
    onUpdate: (value: R) => void,
    onError?: (err: RtDbError) => void,
  ): () => void {
    const key = JSON.stringify(query.json);
    let sub = this.subsByKey.get(key);
    if (!sub) {
      const queryId = `sub-${++this.counter}`;
      assertFrameFits({ type: "subscribe", queryId, query: query.json });
      sub = {
        queryId,
        query: query.json,
        key,
        listeners: new Set(),
        hasValue: false,
        optimistic: false,
        errorListeners: new Set(),
        retries: 0,
        retryTimer: null,
      };
      this.subsByKey.set(key, sub);
      this.subsById.set(sub.queryId, sub);
      if (this.authState === "authenticated") {
        this.send({ type: "subscribe", queryId: sub.queryId, query: sub.query });
      }
    }
    const listener = onUpdate as (value: unknown) => void;
    sub.listeners.add(listener);
    if (onError) {
      sub.errorListeners.add(onError);
    }
    if (sub.hasValue) {
      listener(sub.last);
    }

    const owner = sub;
    let released = false;
    return () => {
      // A repeated call must not reach a newer subscription of the same query.
      const current = this.subsByKey.get(key);
      if (released || current !== owner) {
        return;
      }
      released = true;
      current.listeners.delete(listener);
      if (onError) {
        current.errorListeners.delete(onError);
      }
      if (current.listeners.size === 0) {
        this.clearRetry(current);
        this.subsByKey.delete(key);
        this.subsById.delete(current.queryId);
        if (this.authState === "authenticated") {
          this.send({ type: "unsubscribe", queryId: current.queryId });
        }
      }
    };
  }

  /**
   * `opts.idempotencyKey` is an idempotency key, not a display/tracking id:
   * supply the *same* value again to safely retry a mutation whose result you
   * never received (e.g. after a dropped connection) instead of double-applying
   * it. The server fingerprints the transaction. While the key is live (5
   * minutes by default), the same key with the same transaction replays the
   * first result, and the same key with a different transaction applies nothing
   * and rejects with code `IDEMPOTENCY_MISMATCH`. Omit it for ordinary
   * at-most-once calls (today's default behavior).
   *
   * `opts.mutId` is a deprecated alias for `opts.idempotencyKey` and remains
   * accepted for backwards compatibility; it is unrelated to the wire-only
   * `mutId` reply-correlation field.
   *
   * With the `offlineQueue` option enabled, calls made while the client cannot
   * dispatch (and in-flight calls whose connection drops before they were
   * acknowledged) queue for replay on reconnect, in call order, each carrying
   * its original idempotency key; see {@link RtDbClientOptions.offlineQueue}
   * for the full semantics.
   */
  mutate(
    txn: TransactionJson,
    opts?: {
      idempotencyKey?: string;
      /** @deprecated use `idempotencyKey`. Unrelated to the wire reply-correlation field. */
      mutId?: string;
    },
  ): Promise<StepResult[]> {
    const mutId = `mut-${++this.counter}`;
    return new Promise<StepResult[]>((resolve, reject) => {
      if (this.stopped) {
        reject(new RtDbError("INTERNAL", "client is closed"));
        return;
      }
      // `""` is no key, as on the server: sent as one, an offline replay of the
      // call would not be deduplicated.
      const callerKey = (opts?.idempotencyKey ?? opts?.mutId) || undefined;
      // ARC-133: only set `idempotencyKey` when it has a value. With
      // exactOptionalPropertyTypes the `?:` field cannot accept a literal
      // `undefined`, so the ?? chain must resolve to either a real key or
      // omission (absence = server generates one), never an explicit undefined.
      // When the offline queue is enabled a key is ALWAYS present — the caller's
      // if supplied, otherwise a client-minted one — so a replayed entry can
      // never double-apply against the server's dedup table.
      const idempotencyKey =
        callerKey !== undefined ? callerKey : this.offline ? this.mintOfflineKey(mutId) : undefined;
      const entry: QueuedMutate = {
        mutId,
        ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
        txn,
        resolve,
        reject,
        queuedAt: this.now(),
      };
      // Checked before the call is registered anywhere: the server drops the
      // whole connection over it, and a queued copy would be resent forever.
      const oversize = frameSizeError(mutateFrame(entry));
      if (oversize) {
        reject(oversize);
        return;
      }
      // Overlay the projected effect on every active subscription before the
      // round-trip. Computed synchronously so `onUpdate` fires before this
      // promise even resolves; replaced by the next queryUpdate, else reverted at
      // mutateOk or on failure.
      if (this.optimistic) {
        this.applyOptimistic(mutId, txn);
      }
      if (this.canDispatch()) {
        this.dispatchMutate(entry);
      } else if (this.offline) {
        this.pruneOfflineQueue();
        this.offlineQueue.push(entry);
        this.waitTurn(this.offlineJob(entry));
      } else {
        // Never sent yet: flush once, when the session or the window allows.
        this.unsentMutates.push(entry);
        this.waitTurn(this.mutateJob(entry));
      }
    });
  }

  /** Schedules `txn` for `when`. Resolves with the new schedule `{id}` on
   * `scheduleOk`; rejects with `RtDbError` on `scheduleErr` (e.g. a bad cron
   * expression — the server validates cron). While unauthenticated, the request
   * queues and fires on the next `authOk`, mirroring `mutate`. Pass `external`
   * to create an external job instead: one never executed by the server — an
   * application worker claims it via `POST /api/schedule/claim` (a
   * `claimSchedules` HTTP-client call) and finalizes with the returned
   * `leaseGeneration` fencing token. */
  schedule(txn: TransactionJson, when: ScheduleWhen, external?: boolean): Promise<{ id: string }> {
    return this.queueSchedule<{ id: string }>({
      kind: "schedule",
      when,
      txn,
      ...(external === true && { external: true as const }),
    });
  }

  /** Cancels a scheduled job. Resolves `true` on `scheduleAck.ok:true`; a bare
   * `ok:false` (unknown/already-terminal job) resolves `false` — not an error;
   * `ok:false` carrying an `error` rejects. */
  cancelSchedule(id: string): Promise<boolean> {
    return this.queueSchedule<boolean>({ kind: "cancel", id });
  }

  /** Pauses a scheduled job until `resumeSchedule`. Same ack contract as
   * `cancelSchedule`. */
  pauseSchedule(id: string): Promise<boolean> {
    return this.queueSchedule<boolean>({ kind: "pause", id });
  }

  /** Resumes a paused scheduled job. Same ack contract as `cancelSchedule`. */
  resumeSchedule(id: string): Promise<boolean> {
    return this.queueSchedule<boolean>({ kind: "resume", id });
  }

  /** Lists scheduled jobs. Resolves with the `schedules` array on
   * `listSchedulesOk`. */
  listSchedules(): Promise<ScheduleInfo[]> {
    return this.queueSchedule<ScheduleInfo[]>({ kind: "list" });
  }

  /** Starts a durable workflow run from `spec` (FM-29). Resolves with the new
   * run's `WorkflowInfo` on `startWorkflowOk`; rejects with `RtDbError` on
   * `startWorkflowErr` (e.g. a spec validation failure). Queues while
   * unauthenticated exactly like `mutate`. */
  startWorkflow(spec: WorkflowSpec): Promise<WorkflowInfo> {
    return this.queueWorkflow<WorkflowInfo>({ kind: "start", spec });
  }

  /** Cancels a pending/running workflow by id (FM-29). Resolves `true` on
   * `workflowAck.ok:true`; a bare `ok:false` (unknown/terminal run) resolves
   * `false` — not an error; `ok:false` carrying an `error` rejects. */
  cancelWorkflow(id: string): Promise<boolean> {
    return this.queueWorkflow<boolean>({ kind: "cancel", id });
  }

  /** Delivers a named signal to a waiting run's `awaitSignal` step. Resolves
   * `true` on `workflowAck.ok:true` (latest-wins: the payload overwrites any
   * earlier unconsumed delivery); typed failures reject via the ack's `error`
   * envelope — unknown id (`NOT_FOUND`), not waiting / name mismatch
   * (`CONFLICT`). */
  signalWorkflow(id: string, name: string, payload?: unknown): Promise<boolean> {
    return this.queueWorkflow<boolean>({
      kind: "signal",
      id,
      name,
      ...(payload === undefined ? {} : { payload }),
    });
  }

  /** Lists workflow runs, newest first, optionally filtered by `status`
   * (FM-29). Resolves with the `workflows` array on `listWorkflowsOk`. A list
   * failure arrives typed `startWorkflowErr` (the frame vocabulary has no
   * `listWorkflowsErr` — the `listSchedules` precedent). */
  listWorkflows(status?: WorkflowStatus): Promise<WorkflowInfo[]> {
    return this.queueWorkflow<WorkflowInfo[]>({
      kind: "list",
      ...(status === undefined ? {} : { status }),
    });
  }

  // ---- file storage ----------------------------------------------------------
  //
  // Storage is HTTP-only on the live server; the reactive WS client delegates
  // each call to a transient RtDbHttpClient built from its current connection
  // params. The http client is rebuilt per call rather than cached so a rotated
  // token (setToken / re-auth) is always reflected.

  /** Upload raw bytes (`Uint8Array`/`ArrayBuffer`/`Blob`/`ReadableStream`) to
   * `POST /api/storage/{db}`; resolves with `{ id, sha256, size, contentType }`. */
  upload(body: UploadInput, contentType?: string) {
    return this.httpForStorage().upload(body, contentType);
  }

  /** Delete a stored file — also revokes its public serve URL (idempotent). */
  deleteFile(id: string) {
    return this.httpForStorage().deleteFile(id);
  }

  /** Fetch stored metadata: `{ id, sha256, size, contentType?, creationTime }`. */
  getFileMetadata(id: string) {
    return this.httpForStorage().getFileMetadata(id);
  }

  /** List stored files, newest first (server-capped at 1000). */
  listFiles() {
    return this.httpForStorage().listFiles();
  }

  /** Mint an HMAC-signed, time-limited public URL for one blob (default 1h,
   * max 7d). Unlike `getUrl` this makes a network request. */
  getSignedUrl(id: string, ttlSeconds?: number) {
    return this.httpForStorage().getSignedUrl(id, ttlSeconds);
  }

  /** The public serve URL for `id` — no request is made. */
  getUrl(id: string) {
    return this.httpForStorage().getUrl(id);
  }

  /** The public serve URL with image-transform params appended (`w`/`h`/`fit`/
   * `q`/`format`) — no request is made. */
  transformUrl(id: string, opts: TransformOpts) {
    return this.httpForStorage().transformUrl(id, opts);
  }

  private httpForStorage(): RtDbHttpClient {
    return new RtDbHttpClient({
      url: wsToHttp(this.options.url),
      db: this.options.db,
      token: this.token ?? "",
    });
  }

  // ---- presence -------------------------------------------------------------

  /**
   * Joins presence room `room`, optionally with initial `state`. When `onUpdate`
   * is supplied, it fires on every inbound `presenceSnapshot` for this room
   * (including the first one the server sends on join, which lists the current
   * members). Returns a {@link PresenceHandle}: calling it stops listening but
   * does NOT leave the room — call its `leave()` for that. Mirrors `subscribe`'s
   * send + register pattern, keyed by `room` instead of `queryId`.
   *
   * `onError` receives every `presenceErr` for the room. The server cuts the
   * room name an error echoes to its cap, so a join refused for an oversize
   * name is reported on this room, by its start. One that arrives
   * before the first snapshot may have refused the join, or only an update sent
   * right behind it: a snapshot that still arrives is delivered as usual,
   * `leavePresence` still leaves, the room is not replayed on reconnect, and the
   * next `presence` call for it sends a new join that earlier handles share. A
   * later one (a rate-limited `updatePresence`) leaves the membership and the
   * member list as they are.
   *
   * The join is recorded in `joinedRooms` and the wire frame is sent ONLY when
   * authenticated — same gate as `subscribe`. A pre-auth call buffers the join,
   * and `flushOnAuth` replays it on authOk (exactly how `subsByKey` replays
   * `subscribe` frames), so a direct caller doing `connect(); presence(...)`
   * sends exactly one join, not two.
   */
  presence(
    room: string,
    state?: unknown,
    onUpdate?: (members: PresenceMember[]) => void,
    onError?: (err: RtDbError) => void,
  ): PresenceHandle {
    // A join without state keeps what this connection already published: the
    // server would otherwise set it to null for every member.
    const published = state === undefined ? this.joinedRooms.get(room) : state;
    assertFrameFits({ type: "presence", room, state: published });
    this.refusedRooms.delete(room);
    this.joinedRooms.set(room, published);
    if (state !== undefined) {
      this.presenceExpiry.delete(room);
    }
    this.presenceRefcounts.set(room, (this.presenceRefcounts.get(room) ?? 0) + 1);
    if (onUpdate) {
      hold(this.presenceListeners, room, onUpdate);
    }
    if (onError) {
      hold(this.presenceErrorListeners, room, onError);
    }
    // Changes each time the room is left altogether, after which this handle
    // holds nothing.
    const epoch = this.roomDrops.get(room) ?? 0;
    if (this.authState === "authenticated") {
      this.sendJoin(room);
    }
    let stopped = false;
    const off = () => {
      if (stopped || (this.roomDrops.get(room) ?? 0) !== epoch) {
        return;
      }
      stopped = true;
      if (onUpdate) {
        release(this.presenceListeners, room, onUpdate);
      }
      if (onError) {
        release(this.presenceErrorListeners, room, onError);
      }
    };
    let left = false;
    const leave = () => {
      if (left || (this.roomDrops.get(room) ?? 0) !== epoch) {
        return;
      }
      left = true;
      off();
      this.leavePresence(room);
    };
    return Object.assign(off, { leave });
  }

  /** Broadcasts updated `state` for the current connection in `room`. The
   * server fans out a fresh `presenceSnapshot` to every member of the room.
   * Also updates the cached join state so a reconnect re-joins with the latest.
   * After `ttlMs` the state becomes `null` and the member stays; a re-join
   * sends only what is left of it. A `ttlMs` that is not a positive integer
   * is refused before anything is cached or sent, as the server refuses it on
   * every call: the room's `onError` listeners get `BAD_REQUEST`, and the
   * cached state and its expiry stay as they were.
   * No-op on the wire when not authenticated — without a join the server has
   * no member to update — but still updates `joinedRooms` so the buffered join
   * (if any) replays with the latest state on authOk. */
  updatePresence(room: string, state: unknown, ttlMs?: number): void {
    const frame: ClientMessage =
      ttlMs == null
        ? { type: "presenceState", room, state }
        : { type: "presenceState", room, state, ttlMs };
    if (ttlMs != null && (!Number.isInteger(ttlMs) || ttlMs <= 0)) {
      const error = new RtDbError("BAD_REQUEST", "ttl must be positive");
      const listeners = [...(this.presenceErrorListeners.get(room)?.keys() ?? [])];
      for (const fn of listeners) {
        isolate(() => fn(error));
      }
      return;
    }
    assertFrameFits(frame);
    if (this.joinedRooms.has(room)) {
      this.joinedRooms.set(room, state);
      if (ttlMs == null) {
        this.presenceExpiry.delete(room);
      } else {
        this.presenceExpiry.set(room, this.monotonicNow() + ttlMs);
      }
    }
    if (this.authState === "authenticated") {
      this.send(frame);
    }
  }

  /** Leaves presence room `room`: drops one outstanding join interest (from a
   *  matching `presence()` call) and, when the LAST listener detaches, clears
   *  local state (`joinedRooms`, listeners) and sends the wire `leavePresence`
   *  frame (only when authenticated). This refcounting keeps a shared room alive
   *  until every `usePresence(room)` / `presence(room)` consumer has detached —
   *  the server models one membership per conn+room, so the wire leave must fire
   *  once, not once per listener. Local state is cleared regardless of auth
   *  state on the final detach so a buffered pre-auth join does not replay after
   *  the caller has left.
   *
   *  It names only the room, so a repeated call releases another caller's join.
   *  The `leave()` of a {@link PresenceHandle} releases its own, once. */
  leavePresence(room: string): void {
    const count = this.presenceRefcounts.get(room) ?? 0;
    if (count > 1) {
      // Other listeners still hold this room — drop one join interest only.
      this.presenceRefcounts.set(room, count - 1);
      return;
    }
    if (count <= 0) {
      // Not joined (or already left) — no-op, never a duplicate wire leave.
      return;
    }
    // count === 1: last detach — tear down fully.
    this.dropRoom(room);
    if (this.authState === "authenticated") {
      this.send({ type: "leavePresence", room });
    }
  }

  // ---- change feed ----------------------------------------------------------

  /**
   * Subscribes to the per-db change feed over the WebSocket. `onBatch` receives
   * ops in `seq` order, deduplicated by `(feedEpoch, seq)` (delivery is
   * at-least-once, so replays after a reconnect are dropped), then the client
   * acks the batch. The first frame after subscribing may carry no ops; it is
   * not delivered. A callback that throws is logged, and its batch still counts
   * as delivered and is acked. On every (re)connect the feed re-subscribes from the last
   * processed seq. A `feedErr` (e.g. `CURSOR_EXPIRED`, meaning resync over the
   * HTTP changes path) is passed to `onError` as an {@link RtDbError} and the
   * feed is torn down with no automatic retry. Returns an unsubscribe.
   */
  subscribeChanges(
    opts: SubscribeChangesOptions,
    onBatch: (ops: ChangeOp[], meta: ChangeBatchMeta) => void,
    onError?: (err: RtDbError) => void,
  ): () => void {
    return this.addChangeFeed(opts, onBatch, onError);
  }

  private addChangeFeed(
    opts: SubscribeChangesOptions,
    onBatch: (ops: ChangeOp[], meta: ChangeBatchMeta) => void,
    onError?: (err: RtDbError) => void,
    onClose?: () => void,
  ): () => void {
    const feedId = `feed-${++this.counter}`;
    const sub: ChangeFeedSub = {
      feedId,
      tables: opts.tables ? [...opts.tables] : [],
      since: opts.since,
      feedEpoch: opts.feedEpoch,
      onBatch,
      onError,
      onClose,
    };
    if (onClose && this.stopped) {
      onClose();
      return () => {};
    }
    sendFeedSubscribe(sub, assertFrameFits);
    this.changeFeeds.set(feedId, sub);
    if (this.authState === "authenticated") {
      this.sendFeedSubscribe(sub);
    }
    return () => {
      if (this.changeFeeds.delete(feedId) && this.authState === "authenticated") {
        this.send({ type: "feedUnsubscribe", feedId });
      }
    };
  }

  /**
   * Async-iterable wrapper over {@link subscribeChanges}: yields each delivered
   * batch. A `feedErr` rejects the pending/next `next()`; `return()` (or
   * breaking out of `for await`) unsubscribes. `close()` ends the iterator.
   */
  changes(opts: SubscribeChangesOptions = {}): AsyncIterableIterator<{
    ops: ChangeOp[];
    meta: ChangeBatchMeta;
  }> {
    return iterateChanges(
      (options, onBatch, onError, onClose) =>
        this.addChangeFeed(options, onBatch, onError, onClose),
      opts,
    );
  }

  private sendFeedSubscribe(sub: ChangeFeedSub): void {
    sendFeedSubscribe(sub, (frame) => this.send(frame));
  }

  private onFeedFrame(msg: Extract<ServerMessage, { type: "feedEvents" | "feedErr" }>): void {
    onFeedFrame(msg, this.changeFeeds, (frame) => this.send(frame));
  }

  /** Mints a `sch-${n}` correlation id and either dispatches (when authenticated)
   * or queues the request for the next `authOk`, exactly like `mutate`. */
  private queueSchedule<T>(msg: ScheduleMsg): Promise<T> {
    const scheduleId = `sch-${++this.counter}`;
    return new Promise<T>((resolve, reject) => {
      if (this.stopped) {
        reject(new RtDbError("INTERNAL", "client is closed"));
        return;
      }
      const entry: QueuedSchedule = {
        scheduleId,
        msg,
        resolve: resolve as (value: unknown) => void,
        reject,
      };
      const oversize = frameSizeError(scheduleFrame(entry));
      if (oversize) {
        reject(oversize);
        return;
      }
      if (this.canDispatch()) {
        this.dispatchSchedule(entry);
      } else {
        // Never sent yet: flush once, when the session or the window allows.
        this.unsentSchedules.push(entry);
        this.waitTurn(this.scheduleJob(entry));
      }
    });
  }

  private dispatchSchedule(entry: QueuedSchedule): void {
    this.pendingSchedules.set(entry.scheduleId, entry);
    this.send(scheduleFrame(entry));
  }

  /** Mints a `wf-${n}` correlation id and either dispatches (when authenticated)
   * or queues the request for the next `authOk`, exactly like `mutate`. */
  private queueWorkflow<T>(msg: WorkflowMsg): Promise<T> {
    const workflowId = `wf-${++this.counter}`;
    return new Promise<T>((resolve, reject) => {
      if (this.stopped) {
        reject(new RtDbError("INTERNAL", "client is closed"));
        return;
      }
      const entry: QueuedWorkflow = {
        workflowId,
        msg,
        resolve: resolve as (value: unknown) => void,
        reject,
      };
      const oversize = frameSizeError(workflowFrame(entry));
      if (oversize) {
        reject(oversize);
        return;
      }
      if (this.canDispatch()) {
        this.dispatchWorkflow(entry);
      } else {
        this.unsentWorkflows.push(entry);
        this.waitTurn(this.workflowJob(entry));
      }
    });
  }

  private dispatchWorkflow(entry: QueuedWorkflow): void {
    this.pendingWorkflows.set(entry.workflowId, entry);
    this.send(workflowFrame(entry));
  }

  /** Projects `txn` onto each subscription's last result and notifies listeners
   * of the overlaid value. Records which subscriptions changed so a rejected
   * mutation can roll them back to the authoritative `serverLast`. */
  private applyOptimistic(mutId: string, txn: TransactionJson): void {
    const overlaid = new Set<Subscription>();
    for (const sub of this.subsByKey.values()) {
      if (!sub.hasValue) {
        continue;
      }
      const projection = projectOptimisticUpdate(sub.query, sub.last, txn, this.now);
      if (projection.overlaid) {
        sub.optimistic = true;
        this.pushValue(sub, projection.value);
        overlaid.add(sub);
      }
    }
    if (overlaid.size > 0) {
      this.optimisticOverlays.set(mutId, overlaid);
    }
  }

  /** Restores every subscription overlaid by `mutId` to its authoritative server
   * value, if it has not already been reconciled by a queryUpdate. Called on
   * every way a mutation ends (success, server error, dropped connection,
   * teardown) so an overlay never outlives the mutation that produced it. */
  private revertOptimistic(mutId: string): void {
    const subs = this.optimisticOverlays.get(mutId);
    if (!subs) {
      return;
    }
    this.optimisticOverlays.delete(mutId);
    for (const sub of subs) {
      if (sub.optimistic && sub.serverLast !== undefined) {
        sub.optimistic = false;
        this.pushValue(sub, sub.serverLast);
      }
    }
  }

  /** Sets a subscription's last value and notifies its listeners. */
  private pushValue(sub: Subscription, value: unknown): void {
    sub.last = value;
    sub.hasValue = true;
    for (const listener of sub.listeners) {
      isolate(() => listener(value));
    }
  }

  /** Drops every cached result, so that a new listener is never handed rows read
   * under an earlier credential. Listeners are not told; they keep what they
   * have until the next `queryUpdate`. */
  private forgetValues(): void {
    for (const sub of this.subsByKey.values()) {
      sub.hasValue = false;
      sub.last = undefined;
      sub.serverLast = undefined;
      sub.optimistic = false;
    }
  }

  private dispatchMutate(entry: QueuedMutate): void {
    this.pendingMutates.set(entry.mutId, entry);
    this.send(mutateFrame(entry));
  }

  private openSocket(): void {
    // Single entry point for opening a connection: cancel any timers, tear down
    // any existing socket (no reconnect), and advance the generation so stale
    // async/timer callbacks abort.
    this.clearTimers();
    this.detachSocket(1000, "reopen");
    const gen = ++this.generation;
    // Armed before any user code runs, so a close() from there clears it.
    this.armAuthTimer(gen);
    this.setConnState(this.reconnectAttempt === 0 ? "connecting" : "reconnecting");
    // SEC-001 phase 2: cookie mode (no `getToken`) — dial immediately and send a
    // tokenless Auth; the browser's HttpOnly `rtdb_session` cookie authenticates
    // the WS upgrade. Testing `getToken` here rather than the `cookieMode` field
    // (which the constructor derives from this same immutable option) is what
    // narrows it to defined below. An explicit `setToken()` credential overrides
    // the tokenless dial: bun/CLI callers have no cookie jar, so dialing
    // tokenless there could never authenticate (the server answers 4401 and the
    // client lands idle while holding a perfectly good token).
    const getToken = this.options.getToken;
    if (getToken === undefined) {
      this.openWithToken(this.hasToken ? this.token : null);
      return;
    }
    let provided: unknown;
    try {
      provided = this.hasToken ? this.token : getToken();
    } catch {
      // Same fallback as a rejection below. A throw out of the reconnect timer
      // would leave nothing armed to dial again.
      this.openWithToken(this.token);
      return;
    }
    if (isThenable(provided)) {
      // A rejected getToken() must not leave the client hanging in
      // "connecting" (nor raise an unhandled promise rejection).
      void provided.then(
        (tok) => {
          if (gen === this.generation && !this.stopped) {
            this.openWithToken(tok as string | null);
          }
        },
        () => {
          // A redial that cannot fetch a token keeps the last one; with none
          // yet, the client lands idle.
          if (gen === this.generation && !this.stopped) {
            this.openWithToken(this.token);
          }
        },
      );
    } else {
      this.openWithToken(provided as string | null);
    }
  }

  private openWithToken(token: string | null): void {
    // `hasToken` stays false: only setToken() pins a credential, so every
    // later dial asks getToken() again.
    if (token !== this.token) {
      this.forgetValues();
    }
    this.token = token;
    if (this.stopped) {
      return;
    }
    if (token == null && !this.cookieMode) {
      this.clearAuthTimer();
      // No credential (initial connect without a token, or sign-out): do not
      // dial a socket — that would spin the reconnect loop forever. Land
      // unauthenticated/idle so an explicit connect() can revive later.
      // Cookie mode is exempt: it dials with a tokenless Auth.
      this.setAuthState("unauthenticated");
      this.setConnState("idle");
      return;
    }
    const socket = this.factory(`${httpToWs(this.options.url)}/sync`);
    this.socket = socket;
    this.sentAt = [];
    this.confirmedRooms.clear();
    // Keep a surfaced "unreachable" across retry dials — flipping back to
    // "authenticating" one backoff after the signal would erase it. Only a
    // authOk, a credential rejection, or a fresh connect()/setToken() clears it.
    if (this.authState !== "unreachable") {
      this.setAuthState("authenticating");
    }

    socket.onopen = () => {
      if (this.token == null && !this.cookieMode) {
        this.clearAuthTimer();
        this.setAuthState("unauthenticated");
        this.setConnState("idle");
        this.detachSocket(1000, "no token");
        return;
      }
      // SEC-001 phase 2: cookie mode sends a tokenless Auth; the browser cookie
      // authenticates the upgrade.
      const auth: ClientMessage =
        this.token == null
          ? { type: "auth", db: this.options.db, protocolVersion: PROTOCOL_VERSION }
          : {
              type: "auth",
              token: this.token,
              db: this.options.db,
              protocolVersion: PROTOCOL_VERSION,
            };
      // No redial can deliver it, so treat it as a rejected credential.
      if (frameSizeError(auth)) {
        this.rejectCredential();
        return;
      }
      this.send(auth);
    };
    socket.onmessage = (ev) => this.handleMessage(ev.data);
    socket.onclose = (ev) => this.handleClose(ev.code);
    socket.onerror = () => {
      this.socket?.close(CLOSE_APP_DROP, "error");
    };
  }

  /** A pending `getToken` and a silent peer fire no event, and connect() is a
   * no-op while "connecting", so an unbounded attempt could never be retried. */
  private armAuthTimer(gen: number): void {
    this.authAttempt = gen;
    this.authTimer = this.setTimeoutImpl(() => {
      if (this.authAttempt !== gen || gen !== this.generation || this.connState === "connected") {
        return;
      }
      // A token that settles from here on must not open a socket.
      this.generation++;
      // A dead peer may never complete the close handshake: do not wait for it.
      this.detachSocket(CLOSE_APP_DROP, "auth timeout");
      this.handleClose(CLOSE_APP_DROP);
    }, AUTH_TIMEOUT_MS);
  }

  private handleMessage(data: unknown): void {
    let msg: ServerMessage;
    try {
      msg = JSON.parse(String(data)) as ServerMessage;
    } catch {
      return;
    }
    switch (msg.type) {
      case "authOk": {
        this.clearAuthTimer();
        // Callbacks below can close() or setToken(); either replaces the socket,
        // and the rest of this handshake then belongs to nobody.
        const socket = this.socket;
        this.setConnState("connected");
        if (this.socket !== socket) break;
        this.authedAt = this.now();
        this.preAuthFailures = 0;
        this.user = msg.user;
        // Resubscribe + flush unsent BEFORE notifying auth listeners, so a
        // listener that subscribes synchronously does not get a duplicate frame.
        this.flushOnAuth();
        if (this.socket !== socket) break;
        this.setAuthState("authenticated");
        if (this.socket !== socket) break;
        this.startHeartbeat();
        break;
      }
      case "authErr":
        // The server answers every pre-auth rejection with `authErr`; only
        // these two codes condemn the credential (its 4401 close set).
        if (msg.error.code === "UNAUTHORIZED" || msg.error.code === "FORBIDDEN") {
          // Terminal from the frame on: the close code can be lost (1006).
          this.rejectCredential(msg.error.code);
        } else {
          this.socket?.close(CLOSE_APP_DROP, "authErr");
        }
        break;
      case "queryUpdate":
      case "subscribeErr":
        this.onQueryUpdate(msg);
        break;
      case "mutateOk":
      case "mutateErr":
        this.onMutateReply(msg);
        break;
      case "scheduleOk":
      case "scheduleErr":
      case "scheduleAck":
      case "listSchedulesOk":
        this.onScheduleReply(msg);
        break;
      case "startWorkflowOk":
      case "startWorkflowErr":
      case "workflowAck":
      case "listWorkflowsOk":
        this.onWorkflowReply(msg);
        break;
      case "presenceSnapshot":
      case "presenceDelta":
      case "presenceErr":
        this.onPresence(msg);
        break;
      case "feedEvents":
      case "feedErr":
        this.onFeedFrame(msg);
        break;
      case "pong":
        this.lastPongAt = this.now();
        break;
    }
  }

  /** Route a `queryUpdate`/`subscribeErr` frame to its subscription's listeners. */
  private onQueryUpdate(
    msg: Extract<ServerMessage, { type: "queryUpdate" | "subscribeErr" }>,
  ): void {
    if (msg.type === "queryUpdate") {
      const sub = this.subsById.get(msg.queryId);
      if (sub) {
        // Authoritative value: it wins over any optimistic overlay.
        sub.serverLast = msg.result;
        sub.optimistic = false;
        sub.retries = 0;
        // No mutation may roll this subscription back past this value.
        for (const overlaid of this.optimisticOverlays.values()) {
          overlaid.delete(sub);
        }
        this.pushValue(sub, msg.result);
      }
      return;
    }
    const sub = this.subsById.get(msg.queryId);
    if (!sub) {
      return;
    }
    if (["RATE_LIMITED", "INTERNAL", "OVERLOADED"].includes(msg.error.code)) {
      this.retrySubscribe(sub);
      return;
    }
    // Any other code (an unknown index, lost access) will not pass on a retry.
    // Remove it from BOTH maps so it is neither resent on reconnect nor left
    // routing updates.
    this.clearRetry(sub);
    this.subsById.delete(sub.queryId);
    this.subsByKey.delete(sub.key);
    const error = RtDbError.fromEnvelope(msg.error);
    for (const fn of sub.errorListeners) {
      isolate(() => fn(error));
    }
  }

  private retrySubscribe(sub: Subscription): void {
    this.clearRetry(sub);
    const delay = this.backoffDelay(sub.retries++);
    sub.retryTimer = this.setTimeoutImpl(() => {
      sub.retryTimer = null;
      if (this.subsById.get(sub.queryId) === sub && this.authState === "authenticated") {
        this.send({ type: "subscribe", queryId: sub.queryId, query: sub.query });
      }
    }, delay);
  }

  private clearRetry(sub: Subscription): void {
    if (sub.retryTimer !== null) {
      this.clearTimeoutImpl(sub.retryTimer);
      sub.retryTimer = null;
    }
  }

  /** A new session resubscribes everything, so pending retries are moot. */
  private clearRetries(): void {
    for (const sub of this.subsByKey.values()) {
      this.clearRetry(sub);
    }
  }

  /** Route a `mutateOk`/`mutateErr` frame to its pending caller, syncing the
   * optimistic-overlay tracking for both outcomes. */
  private onMutateReply(msg: Extract<ServerMessage, { type: "mutateOk" | "mutateErr" }>): void {
    const pending = this.pendingMutates.get(msg.mutId);
    this.pendingMutates.delete(msg.mutId);
    if (msg.type === "mutateOk") {
      // The server pushes before it replies, so an overlay that no queryUpdate
      // cleared (a replayed key, a no-op write) will never be reconciled.
      this.revertOptimistic(msg.mutId);
      try {
        pending?.resolve(parseStepResults(msg.results));
      } catch (error) {
        // The entry is already gone, so nothing else could settle the promise.
        pending?.reject(new RtDbError("INTERNAL", `invalid step result: ${String(error)}`));
      }
      return;
    }
    // Failed: the server never applied it, so roll the overlay back.
    this.revertOptimistic(msg.mutId);
    pending?.reject(RtDbError.fromEnvelope(msg.error));
  }

  /** Route a `scheduleOk`/`scheduleErr`/`scheduleAck`/`listSchedulesOk` frame
   * to its pending caller. */
  private onScheduleReply(
    msg: Extract<
      ServerMessage,
      { type: "scheduleOk" | "scheduleErr" | "scheduleAck" | "listSchedulesOk" }
    >,
  ): void {
    const pending = this.pendingSchedules.get(msg.scheduleId);
    this.pendingSchedules.delete(msg.scheduleId);
    switch (msg.type) {
      case "scheduleOk":
        pending?.resolve({ id: msg.id });
        break;
      case "scheduleErr":
        pending?.reject(RtDbError.fromEnvelope(msg.error));
        break;
      case "scheduleAck":
        if (msg.ok) {
          pending?.resolve(true);
        } else if (msg.error) {
          pending?.reject(RtDbError.fromEnvelope(msg.error));
        } else {
          // Bare ok:false = unknown/terminal job: a no-op, not a failure.
          pending?.resolve(false);
        }
        break;
      case "listSchedulesOk":
        pending?.resolve(msg.schedules);
        break;
    }
  }

  /** Route a `startWorkflowOk`/`startWorkflowErr`/`workflowAck`/
   * `listWorkflowsOk` frame to its pending caller. */
  private onWorkflowReply(
    msg: Extract<
      ServerMessage,
      { type: "startWorkflowOk" | "startWorkflowErr" | "workflowAck" | "listWorkflowsOk" }
    >,
  ): void {
    const pending = this.pendingWorkflows.get(msg.workflowId);
    this.pendingWorkflows.delete(msg.workflowId);
    switch (msg.type) {
      case "startWorkflowOk":
        pending?.resolve(msg.info);
        break;
      case "startWorkflowErr":
        // Also carries ListWorkflows failures: the server types both replies
        // with this frame (no listWorkflowsErr exists), so a pending list
        // entry under the same correlation id rejects here too.
        pending?.reject(RtDbError.fromEnvelope(msg.error));
        break;
      case "workflowAck":
        if (msg.ok) {
          pending?.resolve(true);
        } else if (msg.error) {
          pending?.reject(RtDbError.fromEnvelope(msg.error));
        } else {
          // Bare ok:false = unknown/terminal run: a no-op, not a failure.
          pending?.resolve(false);
        }
        break;
      case "listWorkflowsOk":
        pending?.resolve(msg.workflows);
        break;
    }
  }

  /** Route a `presenceSnapshot`/`presenceDelta`/`presenceErr` frame to its
   * room's listeners. Snapshots replace the room's fold state wholesale;
   * deltas (v3) are folded into it and the folded full LIST is what
   * listeners see. */
  private onPresence(
    msg: Extract<ServerMessage, { type: "presenceSnapshot" | "presenceDelta" | "presenceErr" }>,
  ): void {
    if (msg.type === "presenceSnapshot") {
      // A snapshot is self-contained: replace the fold state and reset
      // `lastSeq` (a snapshot carries no seq, so the snapshot→first-delta
      // transition can land on any seq). Seeded only for rooms this client
      // has joined — a non-member has no baseline to keep.
      if (this.joinedRooms.has(msg.room)) {
        this.presenceFold.set(msg.room, { members: msg.members, lastSeq: null });
        this.confirmedRooms.add(msg.room);
        this.refusedRooms.delete(msg.room);
      }
      this.notifyPresence(msg.room, msg.members);
      return;
    }
    if (msg.type === "presenceDelta") {
      this.onPresenceDelta(msg.room, msg.seq, msg.joined, msg.left, msg.stateChanged);
      return;
    }
    const error = RtDbError.fromEnvelope(msg.error);
    for (const room of this.presenceErrRooms(msg.room, error)) {
      const listeners = [...(this.presenceErrorListeners.get(room)?.keys() ?? [])];
      // With a snapshot the membership stands. Without one it may or may not.
      if (this.joinedRooms.has(room) && !this.confirmedRooms.has(room)) {
        this.refusedRooms.add(room);
      }
      for (const fn of listeners) {
        isolate(() => fn(error));
      }
    }
  }

  /** The rooms a `presenceErr` that echoes `echoed` answers. The server cuts
   * an oversize room name to its cap, so a join refused for its name is echoed
   * under a shorter one. A frame for a room that is not joined, or a name
   * refusal for one that is, answers every joined room without a snapshot on
   * this session whose name is longer and starts with the echo; with none, it
   * answers the room it names. Every other frame answers only that room. */
  private presenceErrRooms(echoed: string, error: RtDbError): string[] {
    const named = this.joinedRooms.has(echoed) ? [echoed] : [];
    const nameRefusal = error.code === "BAD_REQUEST" && error.message === "invalid room name";
    if (echoed.length > 0 && (named.length === 0 || nameRefusal)) {
      const longer = [...this.joinedRooms.keys()].filter(
        (room) =>
          !this.confirmedRooms.has(room) && room.length > echoed.length && room.startsWith(echoed),
      );
      if (longer.length > 0) {
        return longer;
      }
    }
    return named;
  }

  private dropRoom(room: string): void {
    this.roomDrops.set(room, (this.roomDrops.get(room) ?? 0) + 1);
    this.presenceRefcounts.delete(room);
    this.joinedRooms.delete(room);
    this.presenceExpiry.delete(room);
    this.presenceListeners.delete(room);
    this.presenceErrorListeners.delete(room);
    this.presenceFold.delete(room);
    this.confirmedRooms.delete(room);
    this.refusedRooms.delete(room);
  }

  /** Sends the join of a joined room from its cached state. A join frame carries
   * no ttl, so a state that has one is joined as `null` and set again with what
   * is left of it: losing the second frame leaves `null`, not a lasting state. */
  private sendJoin(room: string): void {
    const state = this.joinedRooms.get(room);
    const expiresAt = this.presenceExpiry.get(room);
    if (expiresAt === undefined) {
      this.send({ type: "presence", room, state });
      return;
    }
    this.send({ type: "presence", room, state: null });
    // A newer update or a leave replaces the expiry and sends its own frame.
    const again = () => {
      if (this.presenceExpiry.get(room) !== expiresAt) {
        return;
      }
      const left = expiresAt - this.monotonicNow();
      if (left <= 0) {
        this.joinedRooms.set(room, null);
        this.presenceExpiry.delete(room);
        return;
      }
      const ttlMs = Math.max(1, Math.round(left));
      this.send({ type: "presenceState", room, state, ttlMs });
    };
    // A second frame takes its own turn under the rate limit.
    if (this.draining) {
      this.replay?.unshift(again);
    } else if (this.replay || this.windowFull()) {
      this.enqueue(again);
    } else {
      again();
    }
  }

  /** Fold one `presenceDelta` into the room's fold state and fan out the
   * resulting full member list. A room the client has not joined has no
   * baseline to fold against and is ignored — same as snapshots for unknown
   * rooms. Sequence handling: a stale duplicate (`seq <= lastSeq`) is
   * dropped; a gap (`seq > lastSeq + 1`) means a missed delta, so the fold
   * state is discarded and the room re-joined (an idempotent server-side
   * re-join resets the connection to caught-up=false and the next flush is
   * a full snapshot). An all-empty delta changes nothing, so listeners are
   * not re-notified (mirrors the server's push-on-change contract). */
  private onPresenceDelta(
    room: string,
    seq: number,
    joined?: PresenceMember[],
    left?: string[],
    stateChanged?: PresenceMember[],
  ): void {
    if (!this.joinedRooms.has(room)) {
      return;
    }
    const state = this.presenceFold.get(room);
    if (!state) {
      // Joined but no snapshot baseline yet (cannot happen from a correct
      // server — the first broadcast is always a snapshot — but folding
      // into nothing would silently drop members).
      return;
    }
    if (state.lastSeq !== null && seq <= state.lastSeq) {
      return; // stale duplicate
    }
    if (state.lastSeq !== null && seq > state.lastSeq + 1) {
      // Gap: a delta was missed. Applying it would corrupt the member list.
      this.presenceFold.delete(room);
      this.sendJoin(room);
      return;
    }
    let members = state.members;
    if (joined?.length) {
      const byId = new Map(members.map((m) => [m.connectionId, m]));
      for (const m of joined) {
        byId.set(m.connectionId, m);
      }
      members = [...byId.values()];
    }
    if (left?.length) {
      const dropped = new Set(left);
      members = members.filter((m) => !dropped.has(m.connectionId));
    }
    if (stateChanged?.length) {
      const changed = new Map(stateChanged.map((m) => [m.connectionId, m]));
      members = members.map((m) => changed.get(m.connectionId) ?? m);
    }
    state.members = members;
    state.lastSeq = seq;
    if (joined?.length || left?.length || stateChanged?.length) {
      this.notifyPresence(room, members);
    }
  }

  private notifyPresence(room: string, members: PresenceMember[]): void {
    const set = this.presenceListeners.get(room);
    if (set) {
      for (const fn of set.keys()) {
        isolate(() => fn(members));
      }
    }
  }

  /** Queues every frame the new session is owed and sends what the server's
   * rate limit allows now; the rest follows as the window frees. */
  private flushOnAuth(): void {
    const jobs: Array<() => void> = [];
    for (const sub of this.subsByKey.values()) {
      jobs.push(() => {
        if (this.subsById.get(sub.queryId) === sub) {
          this.send({ type: "subscribe", queryId: sub.queryId, query: sub.query });
        }
      });
    }
    for (const feed of this.changeFeeds.values()) {
      jobs.push(() => {
        if (this.changeFeeds.get(feed.feedId) === feed) {
          this.sendFeedSubscribe(feed);
        }
      });
    }
    // Replay buffered presence joins, mirroring subscription replay above.
    for (const room of this.joinedRooms.keys()) {
      jobs.push(() => {
        if (this.joinedRooms.has(room) && !this.refusedRooms.has(room)) {
          this.sendJoin(room);
        }
      });
    }
    this.pruneOfflineQueue();
    jobs.push(
      ...this.offlineQueue.map((entry) => this.offlineJob(entry)),
      ...this.unsentMutates.map((entry) => this.mutateJob(entry)),
      ...this.unsentSchedules.map((entry) => this.scheduleJob(entry)),
      ...this.unsentWorkflows.map((entry) => this.workflowJob(entry)),
    );
    this.replay = jobs;
    this.drainReplay();
  }

  private drainReplay(): void {
    const jobs = this.replay;
    // A send that drops the socket discards the queue mid-loop.
    while (jobs && this.replay === jobs && jobs.length > 0) {
      this.pruneSendTimes();
      const oldest = this.sentAt[0];
      if (oldest !== undefined && this.sentAt.length >= REPLAY_BURST) {
        this.replayTimer = this.setTimeoutImpl(
          () => {
            this.replayTimer = null;
            this.drainReplay();
          },
          oldest + REPLAY_WINDOW_MS - this.now(),
        );
        return;
      }
      this.draining = true;
      try {
        jobs.shift()?.();
      } finally {
        this.draining = false;
      }
    }
    if (this.replay === jobs) {
      this.replay = null;
    }
  }

  private clearReplay(): void {
    this.replay = null;
    this.waitingPresence.clear();
    if (this.replayTimer !== null) {
      this.clearTimeoutImpl(this.replayTimer);
      this.replayTimer = null;
    }
  }

  private pruneSendTimes(): void {
    const cutoff = this.now() - REPLAY_WINDOW_MS;
    while (this.sentAt.length > 0 && (this.sentAt[0] as number) <= cutoff) {
      this.sentAt.shift();
    }
  }

  private offlineJob(entry: QueuedMutate): () => void {
    return () => {
      this.pruneOfflineQueue();
      takeAndRun(this.offlineQueue, entry, () => this.dispatchMutate(entry));
    };
  }

  private mutateJob(entry: QueuedMutate): () => void {
    return () => takeAndRun(this.unsentMutates, entry, () => this.dispatchMutate(entry));
  }

  private scheduleJob(entry: QueuedSchedule): () => void {
    return () => takeAndRun(this.unsentSchedules, entry, () => this.dispatchSchedule(entry));
  }

  private workflowJob(entry: QueuedWorkflow): () => void {
    return () => takeAndRun(this.unsentWorkflows, entry, () => this.dispatchWorkflow(entry));
  }

  private handleClose(code: number): void {
    if (code === 4401) {
      this.rejectCredential();
      return;
    }
    // Everything below can run user code (rejections revert optimistic overlays,
    // state changes notify). A connect()/setToken()/close() from there advances
    // the generation and owns the client from then on.
    const gen = this.generation;
    this.socket = null;
    this.clearAuthTimer();
    this.clearHeartbeat();
    this.clearReplay();
    this.clearRetries();
    // Delta fold state is per-connection: a reconnect re-joins every room
    // (flushOnAuth) and the server restarts each with a full snapshot.
    this.presenceFold.clear();
    this.confirmedRooms.clear();
    if (this.offline && !this.stopped) {
      // Map insertion order is call order. Pending entries precede the tail
      // that has not yet been sent, including a drop during replay.
      this.offlineQueue.unshift(...this.pendingMutates.values());
      this.pendingMutates.clear();
      this.pruneOfflineQueue();
    } else {
      this.rejectPendingMutates("connection closed before the mutation was acknowledged");
    }
    // Same for in-flight schedule and workflow requests: they are never auto-resent.
    this.rejectPendingSchedules("connection closed before the schedule was acknowledged");
    this.rejectPendingWorkflows("connection closed before the workflow call was acknowledged");
    if (this.stopped) {
      this.setConnState("closed");
      return;
    }
    if (this.authState === "authenticated") {
      // A drop AFTER a completed handshake is a connection blip — reconnect
      // from a clean counter. Only closes that never reached authOk count
      // toward "unreachable" (a credential rejection returned above). The
      // backoff restarts only if the session lasted: a server that accepts and
      // then drops would otherwise be redialed at the base delay forever.
      this.preAuthFailures = 0;
      if (this.now() - this.authedAt >= STABLE_SESSION_MS) {
        this.reconnectAttempt = 0;
      }
    } else {
      this.preAuthFailures += 1;
    }
    if (gen !== this.generation) {
      return;
    }
    // Left as "connected"/"connecting", connect() would be a no-op all backoff.
    this.setConnState("reconnecting");
    if (gen !== this.generation) {
      return;
    }
    this.setAuthState(
      this.authUnreachableAfter > 0 && this.preAuthFailures >= this.authUnreachableAfter
        ? "unreachable"
        : "authenticating",
    );
    if (gen !== this.generation) {
      return;
    }
    // Even in "unreachable" the retry continues — the state is a surfaced
    // signal for the app to render, not a stop.
    this.scheduleReconnect();
  }

  /** The server condemned the credential: drop the socket and land idle. Only an
   * explicit connect() or setToken() dials again. */
  private rejectCredential(code: "UNAUTHORIZED" | "FORBIDDEN" = "UNAUTHORIZED"): void {
    this.clearTimers();
    this.detachSocket(4401, "authErr");
    const gen = ++this.generation;
    this.presenceFold.clear();
    this.confirmedRooms.clear();
    this.preAuthFailures = 0;
    this.reconnectAttempt = 0;
    // Queued calls too: sent after the next dial, they would run under a
    // credential they were not made with.
    this.rejectAllMutates("the server rejected the credential", code);
    this.rejectAllSchedules("the server rejected the credential", code);
    this.rejectAllWorkflows("the server rejected the credential", code);
    this.forgetValues();
    if (gen !== this.generation) {
      return;
    }
    this.setConnState("idle");
    if (gen === this.generation) {
      this.setAuthState("unauthenticated");
    }
  }

  /** Rejects only in-flight (sent, unacked) mutations; never-sent ones stay queued. */
  private rejectPendingMutates(reason: string, code: RtDbErrorCode = "INTERNAL"): void {
    if (this.pendingMutates.size === 0) {
      return;
    }
    const error = new RtDbError(code, reason);
    for (const [mutId, pending] of this.pendingMutates) {
      this.revertOptimistic(mutId);
      pending.reject(error);
    }
    this.pendingMutates.clear();
  }

  /** Rejects every mutation — in-flight, unsent and offline-queued. Used on terminal
   * teardown (close(), setToken(), a rejected credential): none may replay. */
  private rejectAllMutates(reason: string, code: RtDbErrorCode = "INTERNAL"): void {
    this.rejectPendingMutates(reason, code);
    const error = new RtDbError(code, reason);
    for (const entry of [...this.unsentMutates.splice(0), ...this.offlineQueue.splice(0)]) {
      this.revertOptimistic(entry.mutId);
      entry.reject(error);
    }
  }

  private pruneOfflineQueue(): void {
    pruneOfflineQueue(
      this.offlineQueue,
      () => this.now(),
      this.offlineTtlMs,
      (mutId) => this.revertOptimistic(mutId),
    );
  }

  private mintOfflineKey(mutId: string): string {
    return mintOfflineKey(mutId, () => this.random());
  }

  /** Rejects only in-flight (sent, unacked) schedule requests; never-sent ones stay queued. */
  private rejectPendingSchedules(reason: string, code: RtDbErrorCode = "INTERNAL"): void {
    if (this.pendingSchedules.size === 0) {
      return;
    }
    const error = new RtDbError(code, reason);
    for (const entry of this.pendingSchedules.values()) {
      entry.reject(error);
    }
    this.pendingSchedules.clear();
  }

  /** Rejects every schedule request — in-flight and never-sent. Used on terminal teardown. */
  private rejectAllSchedules(reason: string, code: RtDbErrorCode = "INTERNAL"): void {
    this.rejectPendingSchedules(reason, code);
    if (this.unsentSchedules.length === 0) {
      return;
    }
    const error = new RtDbError(code, reason);
    for (const entry of this.unsentSchedules.splice(0)) {
      entry.reject(error);
    }
  }

  /** Rejects only in-flight (sent, unacked) workflow requests; never-sent ones stay queued. */
  private rejectPendingWorkflows(reason: string, code: RtDbErrorCode = "INTERNAL"): void {
    if (this.pendingWorkflows.size === 0) {
      return;
    }
    const error = new RtDbError(code, reason);
    for (const entry of this.pendingWorkflows.values()) {
      entry.reject(error);
    }
    this.pendingWorkflows.clear();
  }

  /** Rejects every workflow request — in-flight and never-sent. Used on terminal teardown. */
  private rejectAllWorkflows(reason: string, code: RtDbErrorCode = "INTERNAL"): void {
    this.rejectPendingWorkflows(reason, code);
    if (this.unsentWorkflows.length === 0) {
      return;
    }
    const error = new RtDbError(code, reason);
    for (const entry of this.unsentWorkflows.splice(0)) {
      entry.reject(error);
    }
  }

  /** Closes the current socket after detaching its handlers, so its `onclose` cannot reconnect. */
  private detachSocket(code: number, reason: string): void {
    const socket = this.socket;
    this.socket = null;
    if (!socket) {
      return;
    }
    socket.onclose = null;
    socket.onmessage = null;
    socket.onopen = null;
    // Not null: some implementations (`ws`) raise an unhandled error when a
    // still-connecting socket is closed with no error listener.
    socket.onerror = () => {};
    try {
      socket.close(code, reason);
    } catch {
      // Ignore invalid-state close (socket already closing/closed).
    }
  }

  private scheduleReconnect(): void {
    const delay = this.backoffDelay(this.reconnectAttempt++);
    const gen = this.generation;
    this.reconnectTimer = this.setTimeoutImpl(() => {
      if (gen === this.generation && !this.stopped) {
        this.openSocket();
      }
    }, delay);
  }

  private backoffDelay(attempt: number): number {
    const raw = Math.min(this.backoff.maxMs, this.backoff.baseMs * 2 ** attempt);
    return raw * (0.5 + this.random() * 0.5);
  }

  private startHeartbeat(): void {
    this.clearHeartbeat();
    if (this.heartbeatMs <= 0) {
      return;
    }
    this.lastPongAt = this.now();
    this.heartbeatTimer = this.setTimeoutImpl(() => this.beat(), this.heartbeatMs);
  }

  private beat(): void {
    if (this.now() - this.lastPongAt >= this.heartbeatMs * 2) {
      this.socket?.close(CLOSE_APP_DROP, "heartbeat timeout");
      return;
    }
    this.send({ type: "ping" });
    this.heartbeatTimer = this.setTimeoutImpl(() => this.beat(), this.heartbeatMs);
  }

  private clearHeartbeat(): void {
    if (this.heartbeatTimer) {
      this.clearTimeoutImpl(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
  }

  private clearReconnectTimer(): void {
    if (this.reconnectTimer) {
      this.clearTimeoutImpl(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  private clearAuthTimer(): void {
    this.authAttempt = null;
    if (this.authTimer) {
      this.clearTimeoutImpl(this.authTimer);
      this.authTimer = null;
    }
  }

  private clearTimers(): void {
    this.clearAuthTimer();
    this.clearHeartbeat();
    this.clearReconnectTimer();
    this.clearReplay();
    this.clearRetries();
  }

  private setAuthState(state: AuthState): void {
    if (state === this.authState) {
      return;
    }
    this.authState = state;
    if (state === "unauthenticated") {
      this.user = null;
    }
    for (const cb of this.authListeners) {
      isolate(() => cb(this.authState, this.user));
    }
  }

  private setConnState(state: ConnectionState): void {
    if (state === this.connState) {
      return;
    }
    this.connState = state;
    for (const cb of this.connListeners) {
      isolate(() => cb(this.connState));
    }
  }

  private send(message: ClientMessage): void {
    if (!this.socket) {
      return;
    }
    // The heartbeat never waits.
    if (message.type !== "ping" && !this.draining && (this.replay || this.windowFull())) {
      this.hold(message);
      return;
    }
    this.transmit(message);
  }

  private windowFull(): boolean {
    this.pruneSendTimes();
    return this.sentAt.length >= REPLAY_BURST;
  }

  /** Whether a call can go out now, ahead of nothing. */
  private canDispatch(): boolean {
    return (
      this.authState === "authenticated" &&
      this.socket !== null &&
      !this.replay &&
      !this.windowFull()
    );
  }

  /** Queues the job of a call that could not go out. Without a session there is
   * no queue: `flushOnAuth` picks the call up. */
  private waitTurn(job: () => void): void {
    if (this.replay || (this.authState === "authenticated" && this.socket)) {
      this.enqueue(job);
    }
  }

  private hold(message: ClientMessage): void {
    if (message.type === "presenceState") {
      const { room } = message;
      const waiting = this.waitingPresence.get(room);
      if (waiting) {
        waiting.frame = message;
        return;
      }
      const slot = { frame: message as ClientMessage };
      this.waitingPresence.set(room, slot);
      this.enqueue(() => {
        if (this.waitingPresence.get(room) === slot) {
          this.waitingPresence.delete(room);
        }
        this.transmit(slot.frame);
      });
      return;
    }
    // A later update must not move ahead of this join or leave.
    if (message.type === "presence" || message.type === "leavePresence") {
      this.waitingPresence.delete(message.room);
    }
    this.enqueue(() => this.transmit(message));
  }

  private enqueue(job: () => void): void {
    this.replay ??= [];
    this.replay.push(job);
    if (!this.draining && this.replayTimer === null) {
      this.drainReplay();
    }
  }

  private transmit(message: ClientMessage): void {
    this.pruneSendTimes();
    this.sentAt.push(this.now());
    this.socket?.send(JSON.stringify(message));
  }
}

/** A room's callbacks, each with the number of handles holding it. */
type Holders<F> = Map<F, number>;

function hold<F>(rooms: Map<string, Holders<F>>, room: string, callback: F): void {
  const holders: Holders<F> = rooms.get(room) ?? new Map();
  holders.set(callback, (holders.get(callback) ?? 0) + 1);
  rooms.set(room, holders);
}

function release<F>(rooms: Map<string, Holders<F>>, room: string, callback: F): void {
  const holders = rooms.get(room);
  const count = holders?.get(callback);
  if (!holders || count === undefined) {
    return;
  }
  if (count > 1) {
    holders.set(callback, count - 1);
  } else if (holders.delete(callback) && holders.size === 0) {
    rooms.delete(room);
  }
}

function assertFrameFits(frame: ClientMessage): void {
  const error = frameSizeError(frame);
  if (error) {
    throw error;
  }
}

function mutateFrame(entry: QueuedMutate): ClientMessage {
  return {
    type: "mutate",
    mutId: entry.mutId,
    ...(entry.idempotencyKey === undefined ? {} : { idempotencyKey: entry.idempotencyKey }),
    txn: entry.txn,
  };
}

function scheduleFrame({ scheduleId, msg }: QueuedSchedule): ClientMessage {
  switch (msg.kind) {
    case "schedule":
      return {
        type: "schedule",
        scheduleId,
        when: msg.when,
        txn: msg.txn,
        ...(msg.external === true && { external: true as const }),
      };
    case "cancel":
      return { type: "cancelSchedule", scheduleId, id: msg.id };
    case "pause":
      return { type: "pauseSchedule", scheduleId, id: msg.id };
    case "resume":
      return { type: "resumeSchedule", scheduleId, id: msg.id };
    case "list":
      return { type: "listSchedules", scheduleId };
  }
}

function workflowFrame({ workflowId, msg }: QueuedWorkflow): ClientMessage {
  switch (msg.kind) {
    case "start":
      return { type: "startWorkflow", workflowId, spec: msg.spec };
    case "cancel":
      return { type: "cancelWorkflow", workflowId, id: msg.id };
    case "signal":
      return {
        type: "signalWorkflow",
        workflowId,
        id: msg.id,
        name: msg.name,
        ...(msg.payload === undefined ? {} : { payload: msg.payload }),
      };
    case "list":
      return {
        type: "listWorkflows",
        workflowId,
        ...(msg.status === undefined ? {} : { status: msg.status }),
      };
  }
}

/** Runs `run` for an entry still in `list`, removing it. One already rejected or
 * expired is skipped. */
function takeAndRun<T>(list: T[], entry: T, run: () => void): void {
  const at = list.indexOf(entry);
  if (at >= 0) {
    list.splice(at, 1);
    run();
  }
}
