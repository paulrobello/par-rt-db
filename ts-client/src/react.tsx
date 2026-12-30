import {
  createContext,
  createElement,
  type ReactNode,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import type { AuthState, ConnectionState, PresenceHandle, RtDbClient } from "./client.js";
import type { StepResult } from "./mutation.js";
import type { AuthedUser, PresenceMember, TransactionJson } from "./protocol.js";
import type { RtQuery } from "./query.js";

export type { UsePaginatedQueryOptions, UsePaginatedQueryResult } from "./usePaginatedQuery.js";
export { usePaginatedQuery } from "./usePaginatedQuery.js";

const TOKEN_STORAGE_KEY = "rtdb-session-token";

interface RtDbContextValue {
  client: RtDbClient;
  authBaseUrl: string;
  state: AuthState;
  user: AuthedUser | null;
}

const RtDbContext = createContext<RtDbContextValue | null>(null);

function useContextValue(): RtDbContextValue {
  const ctx = useContext(RtDbContext);
  if (!ctx) {
    throw new Error("RtDb hooks must be used within <RtDbProvider>");
  }
  return ctx;
}

/** Required React context provider around every hook in this module. Tracks
 * the client's auth state (re-rendering on sign-in/out) and, in token mode,
 * hydrates/persists the session token from `localStorage`; `authBaseUrl` is
 * the server's HTTP origin used for the OAuth popup and logout. */
export function RtDbProvider(props: {
  client: RtDbClient;
  authBaseUrl: string;
  children: ReactNode;
}): ReactNode {
  const { client, authBaseUrl, children } = props;
  const [state, setState] = useState<AuthState>(() => client.getAuthState());
  const [user, setUser] = useState<AuthedUser | null>(() => client.getUser());

  useEffect(() => {
    // Attach the listener BEFORE setToken/connect so the synchronous
    // authState transitions they trigger are observed, then re-snapshot in
    // case state advanced before the listener was wired or the client was
    // already connected when this provider mounted.
    const off = client.onAuthChange((nextState, nextUser) => {
      setState(nextState);
      setUser(nextUser);
    });
    // Token mode hydrates from localStorage; cookie mode (no `getToken`) connects
    // tokenless and lets the browser's HttpOnly session cookie authenticate the
    // upgrade — it must never read script-readable storage (SEC-002).
    if (!client.cookieMode) {
      const stored =
        typeof localStorage !== "undefined" ? localStorage.getItem(TOKEN_STORAGE_KEY) : null;
      if (stored) {
        client.setToken(stored);
      }
    }
    client.connect();
    setState(client.getAuthState());
    setUser(client.getUser());
    return () => {
      off();
    };
  }, [client]);

  const value = useMemo<RtDbContextValue>(
    () => ({ client, authBaseUrl, state, user }),
    [client, authBaseUrl, state, user],
  );

  return createElement(RtDbContext.Provider, { value }, children);
}

/** Returns the `RtDbClient` instance passed to the enclosing `RtDbProvider`. */
export function useRtDbClient(): RtDbClient {
  return useContextValue().client;
}

/** Subscribe to a live query built by `createApi` (`api.items.query()...`).
 * Returns the query's current result, `undefined` until the first update
 * arrives, and re-renders on every push. Pass `"skip"` to hold the
 * subscription off (result stays `undefined`). Re-subscribes when the
 * serialized query shape changes; an identical shape does not. */
export function useQuery<R>(query: RtQuery<R> | "skip"): R | undefined {
  const { client } = useContextValue();
  const key = query === "skip" ? "skip" : JSON.stringify(query.json);
  // The value carries what it was subscribed for: the effect below runs only
  // after the first render with a new query has been committed.
  const [held, setHeld] = useState<{ client: RtDbClient; key: string; value: R } | null>(null);

  // `key` (the serialized query shape) is the real dependency; a new object
  // with the same shape must not resubscribe. `query`/`setHeld` are read but
  // intentionally excluded — keyed re-subscription is the desired behavior.
  // biome-ignore lint/correctness/useExhaustiveDependencies: re-subscribe keyed by serialized query shape
  useEffect(() => {
    // Drop the prior result, so that returning to an earlier query does not
    // show what it held then; `subscribe` immediately replays a cached value.
    setHeld(null);
    if (query === "skip") {
      return;
    }
    // A throw out of an effect unmounts the React tree.
    try {
      return client.subscribe(query, (value) => setHeld({ client, key, value }));
    } catch (error) {
      console.error("useQuery could not subscribe", error);
    }
  }, [client, key]);

  return held?.client === client && held.key === key ? held.value : undefined;
}

/** Returns a stable `mutate(txn)` function that runs a transaction over the
 * provider's client and resolves with one `StepResult` per step. */
export function useMutation(): (txn: TransactionJson) => Promise<StepResult[]> {
  const { client } = useContextValue();
  return useCallback((txn: TransactionJson) => client.mutate(txn), [client]);
}

const NO_MEMBERS: PresenceMember[] = [];

/**
 * Subscribes to presence room `room`: joins on mount, returns the current
 * `members` list (re-rendered on every `presenceSnapshot`), and leaves on
 * unmount. Mirrors `useQuery`'s mount/subscribe/teardown lifecycle: `room` is
 * the real dependency, so changing it leaves the old room and joins the new.
 */
export function usePresence(room: string): {
  /**
   * The current list of members in the presence room.
   */
  members: PresenceMember[];
  /**
   * Updates the current client's presence state in the room. Throws
   * `BAD_REQUEST` for a state too large to send, so call it from an event
   * handler, or catch it when calling from an effect.
   */
  updatePresence: (state: unknown, ttlMs?: number) => void;
  /**
   * Explicitly leaves the presence room.
   */
  leavePresence: () => void;
} {
  const { client } = useContextValue();
  const [held, setHeld] = useState<{
    client: RtDbClient;
    room: string;
    members: PresenceMember[];
  } | null>(null);
  const members = held?.client === client && held.room === room ? held.members : NO_MEMBERS;

  // `client` and `room` are both read inside the effect and listed as deps —
  // exhaustive. Changing `room` leaves the old room and joins the new.
  const release = useRef<(() => void) | null>(null);

  useEffect(() => {
    setHeld(null);
    release.current = null;
    // A throw out of an effect unmounts the React tree.
    let join: PresenceHandle;
    try {
      join = client.presence(room, undefined, (next) =>
        setHeld({ client, room, members: next }),
      );
    } catch (error) {
      console.error("usePresence could not join", error);
      return;
    }
    // The client counts joins per room, so this hook releases only its own.
    release.current = join.leave;
    return join.leave;
  }, [client, room]);

  const updatePresence = useCallback(
    (state: unknown, ttlMs?: number) => client.updatePresence(room, state, ttlMs),
    [client, room],
  );
  const leavePresence = useCallback(() => release.current?.(), []);

  return { members, updatePresence, leavePresence };
}

/** Tracks the client's WebSocket connection state, re-rendering on every
 * change. */
export function useConnectionState(): ConnectionState {
  const { client } = useContextValue();
  const [state, setState] = useState<ConnectionState>(() => client.getConnectionState());
  useEffect(() => {
    const off = client.onConnectionChange((next) => setState(next));
    // Re-snapshot in case state advanced between the initial useState snapshot
    // and wiring the listener (e.g. the provider's connect() fired first).
    setState(client.getConnectionState());
    return off;
  }, [client]);
  return state;
}

/** Every OAuth provider the server ships. The union is the single source of
 *  truth so the signIn signature, the popup helper, and the convenience
 *  exports cannot drift apart. Keep this in sync with `server/src/auth`. */
export type OAuthProvider = "github" | "google" | "gitlab" | "microsoft" | "apple" | "oidc";

/** The auth surface for React: current `state` + `user`, plus `signIn`
 * (OAuth popup; provider defaults to GitHub), `signInAnonymous` (gated by
 * the server's anonymous flag), and `signOut`. Works in both cookie mode
 * (HttpOnly session cookie; no script-readable credential) and token mode
 * (`getToken` + storage). */
export function useRtDbAuth(): {
  /**
   * The current authentication state.
   */
  state: AuthState;
  /**
   * The currently authenticated user, or null if unauthenticated.
   */
  user: AuthedUser | null;
  /**
   * Triggers an OAuth sign-in flow (defaults to GitHub).
   */
  signIn: (provider?: OAuthProvider) => Promise<void>;
  /**
   * Triggers an anonymous sign-in flow if enabled on the server. The server
   * requires the body to name a registered, anonymous-enabled database
   * (RT-173): `db` defaults to the client's configured database.
   */
  signInAnonymous: (db?: string) => Promise<void>;
  /**
   * Triggers sign-out and clears all credentials.
   */
  signOut: () => Promise<void>;
} {
  const { client, authBaseUrl, state, user } = useContextValue();

  const signIn = useCallback(
    async (provider: OAuthProvider = "github") => {
      // The OAuth popup runs in both modes; the server sets the HttpOnly
      // session cookie on its callback regardless. Token mode persists the
      // posted-back token; cookie mode begins with `mode=cookie` (SEC-207) so
      // the poll response carries no token at all, then re-dials tokenless so
      // the now-set cookie authenticates — no script-readable credential
      // (SEC-002). All providers share one `/auth/{provider}/begin` +
      // `/auth/state` flow.
      if (client.cookieMode) {
        await signInWithOAuthCookie(authBaseUrl, provider);
        client.setToken(null);
      } else {
        const token = await signInWithOAuth(authBaseUrl, provider);
        if (typeof localStorage !== "undefined") {
          localStorage.setItem(TOKEN_STORAGE_KEY, token);
        }
        client.setToken(token);
      }
    },
    [client, authBaseUrl],
  );

  // Anonymous sign-in: a direct POST (no OAuth popup). The server mints an
  // ephemeral user + session when RTDB_AUTH_ANONYMOUS_ENABLED is on; the
  // response sets the HttpOnly cookie (cookie mode) AND returns the session
  // token (token mode). A disabled server replies 403, which rejects here.
  // RT-173: the body must name a registered, anonymous-enabled database —
  // the client's configured `db` unless overridden.
  const signInAnonymous = useCallback(
    async (db?: string) => {
      const resp = await fetch(`${authBaseUrl.replace(/\/+$/, "")}/auth/anonymous`, {
        method: "POST",
        credentials: "include",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ db: db ?? client.db }),
      });
      if (!resp.ok) {
        throw new Error(`anonymous sign-in failed: ${resp.status}`);
      }
      if (client.cookieMode) {
        client.setToken(null);
      } else {
        const body = (await resp.json()) as { token: string };
        if (typeof localStorage !== "undefined") {
          localStorage.setItem(TOKEN_STORAGE_KEY, body.token);
        }
        client.setToken(body.token);
      }
    },
    [client, authBaseUrl],
  );

  const signOut = useCallback(async () => {
    if (client.cookieMode) {
      // Cookie mode: the browser sends the HttpOnly cookie, the server clears
      // it, then re-dial tokenless (no cookie -> unauthenticated). No localStorage.
      await fetch(`${authBaseUrl.replace(/\/+$/, "")}/auth/logout`, {
        method: "POST",
        credentials: "include",
      }).catch(() => undefined);
      client.setToken(null);
    } else {
      const token =
        typeof localStorage !== "undefined" ? localStorage.getItem(TOKEN_STORAGE_KEY) : null;
      if (token) {
        await fetch(`${authBaseUrl.replace(/\/+$/, "")}/auth/logout`, {
          method: "POST",
          headers: { Authorization: `Bearer ${token}` },
        }).catch(() => undefined);
      }
      if (typeof localStorage !== "undefined") {
        localStorage.removeItem(TOKEN_STORAGE_KEY);
      }
      client.setToken(null);
    }
  }, [client, authBaseUrl]);

  return { state, user, signIn, signInAnonymous, signOut };
}

/** Renders `children` only while the auth state is `"authenticated"`. */
export function Authenticated(props: { children: ReactNode }): ReactNode {
  return useContextValue().state === "authenticated" ? props.children : null;
}

/** Renders `children` only while the auth state is `"unauthenticated"`. */
export function Unauthenticated(props: { children: ReactNode }): ReactNode {
  return useContextValue().state === "unauthenticated" ? props.children : null;
}

/** Renders `children` only while the auth state is `"authenticating"`. */
export function AuthLoading(props: { children: ReactNode }): ReactNode {
  return useContextValue().state === "authenticating" ? props.children : null;
}

/** Interval between `/auth/state` polls during an OAuth sign-in flow. */
export const OAUTH_POLL_INTERVAL_MS = 800;
/** Maximum time to poll `/auth/state` before an OAuth sign-in flow times out. */
export const OAUTH_POLL_TIMEOUT_MS = 180_000;

/** One poll of `/auth/state`; resolves with the token on `complete`.
 *  Cookie mode (SEC-207) accepts a tokenless `complete` — the HttpOnly cookie
 *  set by the callback is the credential, and the server omits the token from
 *  the body. A transient fetch failure or malformed body keeps polling
 *  (returns `{ done: false }`); only a terminal `expired`/`error` status
 *  rejects. `sessionId` (bearer-mode logins only) is the non-secret half of
 *  the durable session-revoke capability and `expiresAt` its absolute expiry
 *  bound on SERVER time — the tombstone-sweep instant; the server omits both
 *  halves otherwise. It is a retry bound, not a proof: a client clock ahead of
 *  the server reaches it early (see revokeOAuthSession for the sound rule). */
async function pollOAuthState(
  apiBase: string,
  state: string,
  cookieMode: boolean,
): Promise<
  | {
      done: true;
      token: string | undefined;
      sessionId: string | undefined;
      expiresAt: number | undefined;
    }
  | { done: false }
> {
  let resp: Response;
  try {
    // SEC-121: send credentials so the `rtdb-oauth-state` cookie (set at
    // /begin, a server-keyed MAC of `state`) is attached. Without it the server
    // rejects the poll as if the flow had expired — a leaked `state` URL
    // alone cannot poll. A browser flow here is default/cookie delivery, so
    // the capability halves are simply absent from the body; types stay
    // truthful either way.
    resp = await fetch(`${apiBase}/auth/state?state=${encodeURIComponent(state)}`, {
      credentials: "include",
    });
  } catch {
    return { done: false };
  }
  if (!resp.ok) return { done: false };
  let data: {
    status?: string;
    token?: string;
    sessionId?: string;
    expiresAt?: number;
  };
  try {
    data = (await resp.json()) as {
      status?: string;
      token?: string;
      sessionId?: string;
      expiresAt?: number;
    };
  } catch {
    return { done: false };
  }
  if (data.status === "complete" && (cookieMode || typeof data.token === "string")) {
    return { done: true, token: data.token, sessionId: data.sessionId, expiresAt: data.expiresAt };
  }
  if (data.status === "expired" || data.status === "error") {
    throw new Error(data.status === "expired" ? "sign-in expired" : "sign-in failed");
  }
  return { done: false };
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Credential delivery requested at `/auth/{provider}/begin`. `"default"`
 *  resolves with the poll's token (the server also sets the session cookie).
 *  `"cookie"` (SEC-207) is cookie-only — no token in any body. `"bearer"` is
 *  token-only (the server never sets a cookie) and the only delivery that
 *  carries the durable session-revoke capability: `revokeSecret` in the begin
 *  response, `sessionId` + `expiresAt` in the poll's `complete` body. A
 *  bearer begin also returns `loginUrl` — the server-served bootstrap page a
 *  NON-browser initiator's human opens instead of `authorizeUrl` (see
 *  `docs/OAUTH_SETUP.md`, "CLI login flow"). */
type OAuthDelivery = "default" | "cookie" | "bearer";

/** What a completed flow hands back: the credential plus, for bearer
 *  deliveries, the once-only halves of the durable session-revoke capability
 *  (`undefined` for the other deliveries — the server omits the fields). */
interface OAuthFlowResult {
  token: string | undefined;
  sessionId: string | undefined;
  revokeSecret: string | undefined;
  expiresAt: number | undefined;
}

/**
 * Shared begin + poll relay. In cookie mode (SEC-207) `begin` carries
 * `mode=cookie` so the server omits the token from the poll's `complete` —
 * resolving with `undefined` (the HttpOnly cookie is the credential). Token
 * mode always resolves with the token string; bearer delivery additionally
 * resolves the revoke-capability halves (begin's one-time `revokeSecret`,
 * the poll's `sessionId` + `expiresAt`).
 */
async function beginOAuthFlow(
  baseUrl: string,
  provider: OAuthProvider,
  delivery: OAuthDelivery,
): Promise<OAuthFlowResult> {
  const api = baseUrl.replace(/\/+$/, "");
  const spaOrigin = window.location.origin;
  const modeQuery = delivery === "default" ? "" : `&mode=${delivery}`;
  const beginResp = await fetch(
    `${api}/auth/${provider}/begin?origin=${encodeURIComponent(spaOrigin)}${modeQuery}`,
    { credentials: "include" },
  );
  if (!beginResp.ok) {
    throw new Error(`could not start sign-in (${beginResp.status})`);
  }
  const began = (await beginResp.json()) as {
    authorizeUrl: string;
    state: string;
    revokeSecret?: string;
    loginUrl?: string;
  };
  window.open(began.authorizeUrl, "rtdb-auth", "noopener,noreferrer,width=600,height=700");
  const deadline = Date.now() + OAUTH_POLL_TIMEOUT_MS;
  while (Date.now() < deadline) {
    const r = await pollOAuthState(api, began.state, delivery === "cookie");
    if (r.done) {
      return {
        token: r.token,
        sessionId: r.sessionId,
        revokeSecret: began.revokeSecret,
        expiresAt: r.expiresAt,
      };
    }
    await sleep(OAUTH_POLL_INTERVAL_MS);
  }
  throw new Error("sign-in timed out");
}

/**
 * Begins a provider OAuth flow, opens the authorize URL in a `noopener`
 * popup (SEC-012 tabnabbing hardening), and polls `/auth/state` until the
 * session token is ready. `noopener` means `window.open` returns null, so the
 * old postMessage/closed-poll relay is replaced by this poll.
 */
function signInWithOAuth(baseUrl: string, provider: OAuthProvider): Promise<string> {
  return beginOAuthFlow(baseUrl, provider, "default").then((r) => {
    // Token mode's server response always carries the token; this guard only
    // keeps the typed contract honest without a cast.
    if (r.token === undefined) {
      throw new Error("sign-in completed without a token");
    }
    return r.token;
  });
}

/**
 * Cookie-mode variant (SEC-207): `begin` carries `mode=cookie`, so the poll's
 * `complete` response carries no token — the HttpOnly cookie set by the
 * callback is the only credential. Resolves when the flow completes.
 */
async function signInWithOAuthCookie(baseUrl: string, provider: OAuthProvider): Promise<void> {
  await beginOAuthFlow(baseUrl, provider, "cookie");
}

/** Begins the GitHub OAuth flow and resolves with the session token polled from `/auth/state`. */
export function signInWithGitHub(baseUrl: string): Promise<string> {
  return signInWithOAuth(baseUrl, "github");
}

/** Begins the Google OAuth flow and resolves with the session token polled from `/auth/state`. */
export function signInWithGoogle(baseUrl: string): Promise<string> {
  return signInWithOAuth(baseUrl, "google");
}

/** Begins the generic OIDC flow and resolves with the session token polled from `/auth/state`.
 *  Active only when the server has `RTDB_OIDC_*` configured (any standards-compliant IdP). */
export function signInWithOidc(baseUrl: string): Promise<string> {
  return signInWithOAuth(baseUrl, "oidc");
}

/** Begins the GitLab OAuth flow and resolves with the session token polled from `/auth/state`. */
export function signInWithGitLab(baseUrl: string): Promise<string> {
  return signInWithOAuth(baseUrl, "gitlab");
}

/** Begins the Microsoft (Entra ID / Azure AD v2) OAuth flow and resolves with the
 *  session token polled from `/auth/state`. The server derives the authorize/token
 *  endpoints from `RTDB_MICROSOFT_TENANT`. */
export function signInWithMicrosoft(baseUrl: string): Promise<string> {
  return signInWithOAuth(baseUrl, "microsoft");
}

/** Begins the Apple OAuth flow and resolves with the session token polled from
 *  `/auth/state`. Apple uses `response_mode=form_post`, served by the server's
 *  dedicated POST `/auth/apple/callback`. */
export function signInWithApple(baseUrl: string): Promise<string> {
  return signInWithOAuth(baseUrl, "apple");
}

/** A token-mode OAuth login resolved together with the durable
 *  session-revoke capability (bearer delivery — the server sets no cookie):
 *  `token` feeds `setToken`/`getToken`; `sessionId` + `revokeSecret` are the
 *  two halves `revokeOAuthSession` consumes, and `expiresAt` bounds the
 *  capability's validity on SERVER time (a retry bound, not a proof — see
 *  {@link revokeOAuthSession} for the sound resolution rule). The halves are
 *  delivered once: `revokeSecret` only in the begin response, `sessionId` +
 *  `expiresAt` only in the completion poll. The server omits the fields
 *  outside bearer delivery, so they may be `undefined` even on success —
 *  treat that as "no capability issued", not an error. */
export interface OAuthSessionCapability {
  /** The bearer session token — pass to `RtDbClient`'s `getToken`/`setToken`. */
  token: string;
  /** Non-secret half of the revoke capability (undefined outside bearer delivery). */
  sessionId: string | undefined;
  /** One-time secret half, delivered only in the begin response (undefined outside bearer delivery). */
  revokeSecret: string | undefined;
  /** Server-time instant after which the capability is unresolved-unverifiable (undefined outside bearer delivery). */
  expiresAt: number | undefined;
}

/**
 * Begins a provider OAuth flow in bearer delivery (`mode=bearer`) and
 * resolves with the session token AND the durable session-revoke capability.
 * Persist the `token` on your `RtDbClient` as usual; keep `sessionId` +
 * `revokeSecret` where your app can reach them and wire logout/unbind to
 * `revokeOAuthSession(authBaseUrl, capability.sessionId, capability.revokeSecret)`
 * (retry until `"revoked"`, then give up only per `expiresAt`'s rule). This is
 * the only helper whose login yields the capability — `signInWith*` resolve
 * the token alone — and it sets no cookie, so the token is the only
 * credential. Requires the same server surface as the other helpers (no
 * server-side enablement beyond what bearer delivery already ships).
 */
export async function signInWithOAuthSession(
  baseUrl: string,
  provider: OAuthProvider,
): Promise<OAuthSessionCapability> {
  const r = await beginOAuthFlow(baseUrl, provider, "bearer");
  if (r.token === undefined) {
    throw new Error("sign-in completed without a token");
  }
  return {
    token: r.token,
    sessionId: r.sessionId,
    revokeSecret: r.revokeSecret,
    expiresAt: r.expiresAt,
  };
}

/** Durably revokes ONE OAuth session by its capability pair — `sessionId`
 *  (delivered once in the `/auth/state` poll body for bearer-mode logins)
 *  paired with the begin response's `revokeSecret`. Unlike `/auth/logout`
 *  this needs neither the bearer token nor any admin credential, and unlike
 *  `/auth/state/revoke` it is not bounded by the 10-minute state window —
 *  the capability lives for the session's TTL. `"revoked"` is a confirmed
 *  fence (also the idempotent retry answer, and the answer for an
 *  already-expired row the server still holds); `"unknown"` means the pair
 *  did not match anything (treat as unconfirmed and retry). Skew-safe
 *  resolution rule: retry until `"revoked"`; only after the poll's
 *  `expiresAt` (server time) plus a clock-skew margin AND continued
 *  `"unknown"` may the client stop — resolved-unverifiable, never proven.
 *  A client clock ahead of the server can pass `expiresAt` early, so local
 *  time alone is not proof of expiry. */
export async function revokeOAuthSession(
  baseUrl: string,
  sessionId: string,
  revokeSecret: string,
): Promise<"revoked" | "unknown"> {
  const api = baseUrl.replace(/\/+$/, "");
  const resp = await fetch(`${api}/auth/session/revoke`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ sessionId, revokeSecret }),
  });
  const body = (await resp.json()) as { status?: string };
  return body.status === "revoked" ? "revoked" : "unknown";
}
