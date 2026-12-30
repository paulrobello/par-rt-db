import { act, fireEvent, render, renderHook, screen } from "@testing-library/react";
import { createElement, type ReactNode, useLayoutEffect } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { RtDbClient, type WebSocketLike } from "../src/client.js";
import type { QueryJson } from "../src/protocol.js";
import type { RtQuery } from "../src/query.js";
import {
  Authenticated,
  AuthLoading,
  OAUTH_POLL_INTERVAL_MS,
  OAUTH_POLL_TIMEOUT_MS,
  RtDbProvider,
  signInWithApple,
  signInWithGitHub,
  signInWithGitLab,
  signInWithGoogle,
  signInWithMicrosoft,
  signInWithOAuthSession,
  signInWithOidc,
  Unauthenticated,
  type OAuthProvider,
  useConnectionState,
  usePaginatedQuery,
  usePresence,
  useQuery,
  useRtDbAuth,
} from "../src/react.js";

/** Minimal Response stub for fetch-mocking the OAuth begin/state endpoints. */
function oauthResp(body: unknown, ok = true): Response {
  return { ok, json: async () => body } as unknown as Response;
}

class FakeSocket implements WebSocketLike {
  onopen: (() => void) | null = null;
  onmessage: ((ev: { data: unknown }) => void) | null = null;
  onclose: ((ev: { code: number; reason: string }) => void) | null = null;
  onerror: (() => void) | null = null;
  readonly sent: string[] = [];
  send(d: string) {
    this.sent.push(d);
  }
  close() {}
  open() {
    this.onopen?.();
  }
  deliver(m: unknown) {
    this.onmessage?.({ data: JSON.stringify(m) });
  }
  parsed() {
    return this.sent.map((s) => JSON.parse(s));
  }
}

function setup() {
  const sockets: FakeSocket[] = [];
  const client = new RtDbClient({
    url: "ws://h:8300",
    db: "kanban",
    getToken: () => "tok",
    webSocketFactory: () => {
      const s = new FakeSocket();
      sockets.push(s);
      return s;
    },
    setTimeoutImpl: () => 0 as unknown as ReturnType<typeof setTimeout>,
    clearTimeoutImpl: () => {},
  });
  return { client, sockets };
}

function wrapperFor(client: RtDbClient) {
  return ({ children }: { children?: ReactNode }) =>
    createElement(
      RtDbProvider,
      { client, authBaseUrl: "http://h:8300", children: null },
      children,
    );
}

function QueryItemsView({ query }: { query: RtQuery<Array<{ _id: string }>> }) {
  const items = useQuery(query);
  return <div>{items === undefined ? "loading" : `count:${items.length}`}</div>;
}

function SkipQueryView() {
  const items = useQuery<unknown[]>("skip");
  return <div>{items === undefined ? "skipped" : "has"}</div>;
}

function SignInButton({
  label,
  provider,
  onSignIn,
}: {
  label: string;
  provider?: OAuthProvider;
  onSignIn: (pending: Promise<void>) => void;
}) {
  const { signIn } = useRtDbAuth();
  return (
    <button
      type="button"
      onClick={() => {
        onSignIn(signIn(provider));
      }}
    >
      {label}
    </button>
  );
}

function PaginatedItemsView() {
  const r = usePaginatedQuery<{ _id: string }>(() => ({ table: "items" }), {
    pageSize: 2,
  });
  return (
    <div>
      <span>count:{r.data.length}</span>
      <span>loading:{String(r.loading)}</span>
      <span>hasNext:{String(r.hasNextPage)}</span>
      <button type="button" onClick={() => void r.loadMore()}>
        more
      </button>
    </div>
  );
}

function PaginatedDisabledView() {
  const r = usePaginatedQuery<{ _id: string }>(() => ({ table: "items" }), {
    enabled: false,
  });
  return <div>count:{r.data.length}</div>;
}

function PaginatedRefetchView() {
  const r = usePaginatedQuery<{ _id: string }>(() => ({ table: "items" }), {
    pageSize: 2,
  });
  return (
    <div>
      <span>count:{r.data.length}</span>
      <button type="button" onClick={() => void r.loadMore()}>
        more
      </button>
      <button type="button" onClick={() => void r.refetch()}>
        refetch
      </button>
    </div>
  );
}

function ConnectionStateView() {
  const conn = useConnectionState();
  return <div>conn:{conn}</div>;
}

describe("react bindings", () => {
  it("useQuery returns undefined then the pushed result", async () => {
    const { client, sockets } = setup();
    const q: RtQuery<Array<{ _id: string }>> = { json: { table: "items" } };

    render(
      <RtDbProvider client={client} authBaseUrl="http://h:8300">
        <QueryItemsView query={q} />
      </RtDbProvider>,
    );
    await act(async () => {
      sockets[0].open();
      sockets[0].deliver({ type: "authOk", user: { kind: "user" } });
    });
    expect(screen.getByText("loading")).toBeTruthy();

    const sub = sockets[0].parsed().find((m) => m.type === "subscribe") as { queryId: string };
    await act(async () => {
      sockets[0].deliver({
        type: "queryUpdate",
        queryId: sub.queryId,
        result: [{ _id: "a" }, { _id: "b" }],
      });
    });
    expect(screen.getByText("count:2")).toBeTruthy();
  });

  it("renders auth gates by connection auth state", async () => {
    const { client, sockets } = setup();
    render(
      <RtDbProvider client={client} authBaseUrl="http://h:8300">
        <AuthLoading>loading</AuthLoading>
        <Authenticated>in</Authenticated>
        <Unauthenticated>out</Unauthenticated>
      </RtDbProvider>,
    );
    // authenticating -> AuthLoading
    expect(screen.getByText("loading")).toBeTruthy();
    await act(async () => {
      sockets[0].open();
      sockets[0].deliver({ type: "authOk", user: { kind: "user" } });
    });
    expect(screen.getByText("in")).toBeTruthy();
  });

  it('"skip" suppresses the subscription', async () => {
    const { client, sockets } = setup();
    render(
      <RtDbProvider client={client} authBaseUrl="http://h:8300">
        <SkipQueryView />
      </RtDbProvider>,
    );
    await act(async () => {
      sockets[0].open();
      sockets[0].deliver({ type: "authOk", user: { kind: "user" } });
    });
    expect(screen.getByText("skipped")).toBeTruthy();
    expect(sockets[0].parsed().some((m) => m.type === "subscribe")).toBe(false);
  });

  it("shows AuthLoading (not Unauthenticated) while a stored session reconnects", async () => {
    localStorage.setItem("rtdb-session-token", "stored-tok");
    const { client, sockets } = setup();
    render(
      <RtDbProvider client={client} authBaseUrl="http://h:8300">
        <AuthLoading>loading</AuthLoading>
        <Authenticated>in</Authenticated>
        <Unauthenticated>out</Unauthenticated>
      </RtDbProvider>,
    );
    // A returning user with a stored token must land on AuthLoading during the
    // connect+auth roundtrip, not flash Unauthenticated.
    expect(screen.getByText("loading")).toBeTruthy();
    await act(async () => {
      sockets[0].open();
      sockets[0].deliver({ type: "authOk", user: { kind: "user" } });
    });
    expect(screen.getByText("in")).toBeTruthy();
    localStorage.removeItem("rtdb-session-token");
  });
});

describe("signInWithGitHub (begin + poll relay)", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("begins the flow, opens the authorize URL with noopener, and resolves with the polled token", async () => {
    vi.useFakeTimers();
    const fetchSpy = vi.spyOn(globalThis, "fetch");
    fetchSpy.mockResolvedValueOnce(oauthResp({ authorizeUrl: "about:blank", state: "s1" }));
    fetchSpy.mockResolvedValueOnce(oauthResp({ status: "pending" }));
    fetchSpy.mockResolvedValueOnce(
      oauthResp({ status: "complete", token: "tok-1", user: { kind: "user" } }),
    );
    const openSpy = vi.spyOn(window, "open").mockReturnValue(null);

    const promise = signInWithGitHub("http://h:8300");
    // Drives the begin fetch → first poll (pending) → 800ms sleep → second poll (complete).
    await vi.advanceTimersByTimeAsync(OAUTH_POLL_INTERVAL_MS);

    await expect(promise).resolves.toBe("tok-1");
    expect(fetchSpy).toHaveBeenCalledWith(expect.stringContaining("/auth/github/begin?origin="), {
      credentials: "include",
    });
    expect(fetchSpy).toHaveBeenCalledWith(expect.stringContaining("/auth/state?state=s1"), {
      credentials: "include",
    });
    expect(openSpy).toHaveBeenCalledWith(
      "about:blank",
      "rtdb-auth",
      "noopener,noreferrer,width=600,height=700",
    );
  });

  it("rejects when a poll returns expired", async () => {
    vi.useFakeTimers();
    const fetchSpy = vi.spyOn(globalThis, "fetch");
    fetchSpy.mockResolvedValueOnce(oauthResp({ authorizeUrl: "about:blank", state: "s1" }));
    fetchSpy.mockResolvedValueOnce(oauthResp({ status: "expired" }));

    const promise = signInWithGitHub("http://h:8300");
    // Attach the rejection handler before driving the poll so the rejection
    // doesn't surface as an unhandled rejection when the expired status lands.
    const rejection = expect(promise).rejects.toThrow("sign-in expired");
    await vi.advanceTimersByTimeAsync(OAUTH_POLL_INTERVAL_MS);
    await rejection;
  });

  it("rejects with 'sign-in timed out' after the timeout elapses", async () => {
    // Fake only setTimeout (used by `sleep`); leave Date.now real so we can
    // trip the deadline directly. Advancing the full 180s of fake time would
    // fire happy-dom's internal navigation timeout and emit noisy network
    // errors unrelated to the SDK.
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    const fetchSpy = vi.spyOn(globalThis, "fetch");
    fetchSpy.mockResolvedValueOnce(oauthResp({ authorizeUrl: "about:blank", state: "s1" }));
    // Every /auth/state poll stays pending until the deadline trips.
    fetchSpy.mockResolvedValue(oauthResp({ status: "pending" }));
    vi.spyOn(window, "open").mockReturnValue(null);
    // deadline = 0 + OAUTH_POLL_TIMEOUT_MS; the first loop check passes (0);
    // the check after one pending poll + sleep trips past the deadline.
    vi.spyOn(Date, "now")
      .mockReturnValueOnce(0)
      .mockReturnValueOnce(0)
      .mockReturnValue(OAUTH_POLL_TIMEOUT_MS + 1);

    const promise = signInWithGitHub("http://h:8300");
    const rejection = expect(promise).rejects.toThrow("sign-in timed out");
    await vi.advanceTimersByTimeAsync(OAUTH_POLL_INTERVAL_MS);
    await rejection;
  });
});

describe("signInWithGoogle (begin + poll relay)", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("begins the google flow, opens the authorize URL with noopener, and resolves with the polled token", async () => {
    vi.useFakeTimers();
    const fetchSpy = vi.spyOn(globalThis, "fetch");
    fetchSpy.mockResolvedValueOnce(oauthResp({ authorizeUrl: "about:blank", state: "s1" }));
    fetchSpy.mockResolvedValueOnce(
      oauthResp({ status: "complete", token: "goog-tok", user: { kind: "user" } }),
    );
    const openSpy = vi.spyOn(window, "open").mockReturnValue(null);

    const promise = signInWithGoogle("http://h:8300");
    await vi.advanceTimersByTimeAsync(OAUTH_POLL_INTERVAL_MS);

    await expect(promise).resolves.toBe("goog-tok");
    expect(fetchSpy).toHaveBeenCalledWith(expect.stringContaining("/auth/google/begin?origin="), {
      credentials: "include",
    });
    expect(openSpy).toHaveBeenCalledWith(
      "about:blank",
      "rtdb-auth",
      "noopener,noreferrer,width=600,height=700",
    );
  });
});

describe("signInWithOAuthSession (bearer delivery + revoke capability)", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("begins with mode=bearer and resolves the token plus the revoke-capability halves", async () => {
    vi.useFakeTimers();
    const fetchSpy = vi.spyOn(globalThis, "fetch");
    fetchSpy.mockResolvedValueOnce(
      oauthResp({ authorizeUrl: "about:blank", state: "s1", revokeSecret: "rvs-1" }),
    );
    fetchSpy.mockResolvedValueOnce(oauthResp({ status: "pending" }));
    fetchSpy.mockResolvedValueOnce(
      oauthResp({
        status: "complete",
        token: "tok-cap",
        user: { kind: "user" },
        sessionId: "sid-1",
        expiresAt: 1_700_000_000_000,
      }),
    );
    const openSpy = vi.spyOn(window, "open").mockReturnValue(null);

    const promise = signInWithOAuthSession("http://h:8300", "google");
    // Drives the begin fetch → first poll (pending) → 800ms sleep → second poll (complete).
    await vi.advanceTimersByTimeAsync(OAUTH_POLL_INTERVAL_MS);

    await expect(promise).resolves.toEqual({
      token: "tok-cap",
      sessionId: "sid-1",
      revokeSecret: "rvs-1",
      expiresAt: 1_700_000_000_000,
    });
    const beginUrl = fetchSpy.mock.calls[0]?.[0] as string;
    expect(beginUrl).toContain("/auth/google/begin?origin=");
    expect(beginUrl).toContain("&mode=bearer");
    expect(openSpy).toHaveBeenCalledWith(
      "about:blank",
      "rtdb-auth",
      "noopener,noreferrer,width=600,height=700",
    );
  });

  it("resolves undefined capability halves when the server omits them", async () => {
    vi.useFakeTimers();
    const fetchSpy = vi.spyOn(globalThis, "fetch");
    fetchSpy.mockResolvedValueOnce(oauthResp({ authorizeUrl: "about:blank", state: "s1" }));
    fetchSpy.mockResolvedValueOnce(
      oauthResp({ status: "complete", token: "tok-plain", user: { kind: "user" } }),
    );
    vi.spyOn(window, "open").mockReturnValue(null);

    const promise = signInWithOAuthSession("http://h:8300", "github");
    await vi.advanceTimersByTimeAsync(OAUTH_POLL_INTERVAL_MS);

    await expect(promise).resolves.toEqual({
      token: "tok-plain",
      sessionId: undefined,
      revokeSecret: undefined,
      expiresAt: undefined,
    });
  });

  it("keeps the default-delivery begin URL free of a mode param", async () => {
    vi.useFakeTimers();
    const fetchSpy = vi.spyOn(globalThis, "fetch");
    fetchSpy.mockResolvedValueOnce(oauthResp({ authorizeUrl: "about:blank", state: "s1" }));
    fetchSpy.mockResolvedValueOnce(
      oauthResp({ status: "complete", token: "tok-1", user: { kind: "user" } }),
    );
    vi.spyOn(window, "open").mockReturnValue(null);

    const promise = signInWithGitHub("http://h:8300");
    await vi.advanceTimersByTimeAsync(OAUTH_POLL_INTERVAL_MS);
    await expect(promise).resolves.toBe("tok-1");

    const beginUrl = fetchSpy.mock.calls[0]?.[0] as string;
    expect(beginUrl).toContain("/auth/github/begin?origin=");
    expect(beginUrl).not.toContain("mode=");
  });
});

describe("signInWith* convenience exports (all six providers)", () => {
  // The server ships six providers; each convenience export must hit its own
  // `/auth/{provider}/begin` URL. Iterating the full set here keeps a future
  // provider addition from silently missing its convenience export.
  const cases: Array<[string, (baseUrl: string) => Promise<string>]> = [
    ["github", signInWithGitHub],
    ["google", signInWithGoogle],
    ["gitlab", signInWithGitLab],
    ["microsoft", signInWithMicrosoft],
    ["apple", signInWithApple],
    ["oidc", signInWithOidc],
  ];

  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it.each(cases)(
    "signInWith%s begins the %s flow and resolves with the polled token",
    async (provider, fn) => {
      vi.useFakeTimers();
      const fetchSpy = vi.spyOn(globalThis, "fetch");
      fetchSpy.mockResolvedValueOnce(oauthResp({ authorizeUrl: "about:blank", state: "s1" }));
      fetchSpy.mockResolvedValueOnce(
        oauthResp({ status: "complete", token: `${provider}-tok`, user: { kind: "user" } }),
      );
      vi.spyOn(window, "open").mockReturnValue(null);

      const promise = fn("http://h:8300");
      await vi.advanceTimersByTimeAsync(OAUTH_POLL_INTERVAL_MS);

      await expect(promise).resolves.toBe(`${provider}-tok`);
      expect(fetchSpy).toHaveBeenCalledWith(
        expect.stringContaining(`/auth/${provider}/begin?origin=`),
        { credentials: "include" },
      );
    },
  );
});

describe("useRtDbAuth signIn routing", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
    // Token-mode signIn writes the session token to localStorage on completion
    // (below); clear it so it cannot leak into later tests' assertions.
    localStorage.removeItem("rtdb-session-token");
  });

  it("signIn('google') begins the google flow and persists the token in token mode", async () => {
    vi.useFakeTimers();
    const { client } = setup();
    const fetchSpy = vi.spyOn(globalThis, "fetch");
    fetchSpy.mockResolvedValueOnce(oauthResp({ authorizeUrl: "about:blank", state: "s1" }));
    fetchSpy.mockResolvedValueOnce(
      oauthResp({ status: "complete", token: "goog-tok", user: { kind: "user" } }),
    );
    const openSpy = vi.spyOn(window, "open").mockReturnValue(null);
    let pending: Promise<void> | undefined;

    render(
      <RtDbProvider client={client} authBaseUrl="http://h:8300">
        <SignInButton
          label="google"
          provider="google"
          onSignIn={(p) => {
            pending = p;
          }}
        />
      </RtDbProvider>,
    );

    await act(async () => {
      fireEvent.click(screen.getByText("google"));
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(OAUTH_POLL_INTERVAL_MS);
      await pending;
    });

    expect(fetchSpy).toHaveBeenCalledWith(expect.stringContaining("/auth/google/begin?origin="), {
      credentials: "include",
    });
    expect(openSpy).toHaveBeenCalledWith(
      "about:blank",
      "rtdb-auth",
      "noopener,noreferrer,width=600,height=700",
    );
    // Token mode: the credential persists to localStorage for reconnect hydration.
    expect(localStorage.getItem("rtdb-session-token")).toBe("goog-tok");
  });

  it("signIn() with no argument begins the github flow (default)", async () => {
    vi.useFakeTimers();
    const { client } = setup();
    const fetchSpy = vi.spyOn(globalThis, "fetch");
    fetchSpy.mockResolvedValueOnce(oauthResp({ authorizeUrl: "about:blank", state: "s1" }));
    fetchSpy.mockResolvedValueOnce(
      oauthResp({ status: "complete", token: "gh-tok", user: { kind: "user" } }),
    );
    vi.spyOn(window, "open").mockReturnValue(null);
    let pending: Promise<void> | undefined;

    render(
      <RtDbProvider client={client} authBaseUrl="http://h:8300">
        <SignInButton
          label="default"
          onSignIn={(p) => {
            pending = p;
          }}
        />
      </RtDbProvider>,
    );

    await act(async () => {
      fireEvent.click(screen.getByText("default"));
    });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(OAUTH_POLL_INTERVAL_MS);
      await pending;
    });

    expect(fetchSpy).toHaveBeenCalledWith(expect.stringContaining("/auth/github/begin?origin="), {
      credentials: "include",
    });
    expect(localStorage.getItem("rtdb-session-token")).toBe("gh-tok");
  });
});

describe("useRtDbAuth cookie mode (SEC-002)", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
    localStorage.removeItem("rtdb-session-token");
  });

  // No `getToken` -> cookie mode: the HttpOnly `rtdb_session` cookie authenticates.
  function setupCookie() {
    const sockets: FakeSocket[] = [];
    const client = new RtDbClient({
      url: "ws://h:8300",
      db: "kanban",
      webSocketFactory: () => {
        const s = new FakeSocket();
        sockets.push(s);
        return s;
      },
      setTimeoutImpl: () => 0 as unknown as ReturnType<typeof setTimeout>,
      clearTimeoutImpl: () => {},
    });
    return { client, sockets };
  }

  it("cookieMode is true when no getToken is supplied", () => {
    const { client } = setupCookie();
    expect(client.cookieMode).toBe(true);
  });

  it("signIn does not persist the session token to localStorage", async () => {
    vi.useFakeTimers();
    const { client } = setupCookie();
    expect(client.cookieMode).toBe(true);
    const fetchSpy = vi.spyOn(globalThis, "fetch");
    fetchSpy.mockResolvedValueOnce(oauthResp({ authorizeUrl: "about:blank", state: "s1" }));
    fetchSpy.mockResolvedValueOnce(
      oauthResp({ status: "complete", token: "session-tok", user: { kind: "user" } }),
    );
    vi.spyOn(window, "open").mockReturnValue(null);

    let pending: Promise<void> | undefined;
    render(
      <RtDbProvider client={client} authBaseUrl="http://h:8300">
        <SignInButton
          label="in"
          onSignIn={(p) => {
            pending = p;
          }}
        />
      </RtDbProvider>,
    );

    await act(async () => {
      fireEvent.click(screen.getByText("in"));
    });
    // Resolve the OAuth poll (the server has now set the HttpOnly cookie), then
    // await signIn's continuation so the assertion observes its final state.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(OAUTH_POLL_INTERVAL_MS);
      await pending;
    });

    // SEC-002: the credential must NOT land in script-readable storage.
    expect(localStorage.getItem("rtdb-session-token")).toBeNull();
  });

  // SEC-207: cookie mode begins with `mode=cookie` and completes on a
  // tokenless `complete` — the server never puts the credential in a
  // script-readable body, and the poll must not wait for one.
  it("signIn sends mode=cookie at begin and completes without a token in the poll body", async () => {
    vi.useFakeTimers();
    const { client } = setupCookie();
    const fetchSpy = vi.spyOn(globalThis, "fetch");
    fetchSpy.mockResolvedValueOnce(oauthResp({ authorizeUrl: "about:blank", state: "s1" }));
    fetchSpy.mockResolvedValueOnce(oauthResp({ status: "complete", user: { kind: "user" } }));
    vi.spyOn(window, "open").mockReturnValue(null);

    let pending: Promise<void> | undefined;
    render(
      <RtDbProvider client={client} authBaseUrl="http://h:8300">
        <SignInButton
          label="in"
          onSignIn={(p) => {
            pending = p;
          }}
        />
      </RtDbProvider>,
    );

    await act(async () => {
      fireEvent.click(screen.getByText("in"));
    });
    // The tokenless `complete` must resolve the poll (not spin to timeout).
    await act(async () => {
      await vi.advanceTimersByTimeAsync(OAUTH_POLL_INTERVAL_MS);
      await pending;
    });

    const beginUrl = fetchSpy.mock.calls[0]?.[0] as string;
    expect(beginUrl).toContain("/auth/github/begin?origin=");
    expect(beginUrl).toContain("&mode=cookie");
    expect(localStorage.getItem("rtdb-session-token")).toBeNull();
  });
});

/** Renders an anonymous sign-in button for the RT-173 tests. Lives at file
 * scope: biome's noComponentHookFactories rejects component definitions
 * nested in non-component functions. */
function AnonymousButton({
  db,
  onSignIn,
}: {
  db?: string;
  onSignIn: (pending: Promise<void>) => void;
}) {
  const { signInAnonymous } = useRtDbAuth();
  return (
    <button
      type="button"
      onClick={() => {
        onSignIn(signInAnonymous(db));
      }}
    >
      anon
    </button>
  );
}

describe("useRtDbAuth signInAnonymous (RT-173)", () => {
  function makeClient(tokenMode: boolean) {
    const sockets: FakeSocket[] = [];
    const client = new RtDbClient({
      url: "ws://h:8300",
      db: "kanban",
      ...(tokenMode ? { getToken: () => "tok" } : {}),
      webSocketFactory: () => {
        const s = new FakeSocket();
        sockets.push(s);
        return s;
      },
      setTimeoutImpl: () => 0 as unknown as ReturnType<typeof setTimeout>,
      clearTimeoutImpl: () => {},
    });
    return { client, sockets };
  }

  afterEach(() => {
    vi.restoreAllMocks();
    localStorage.removeItem("rtdb-session-token");
  });

  it("posts the client's db and persists the returned token in token mode", async () => {
    const { client } = makeClient(true);
    const fetchSpy = vi.spyOn(globalThis, "fetch");
    fetchSpy.mockResolvedValueOnce(oauthResp({ token: "anon-tok" }));

    let pending: Promise<void> | undefined;
    render(
      <RtDbProvider client={client} authBaseUrl="http://h:8300">
        <AnonymousButton
          onSignIn={(p) => {
            pending = p;
          }}
        />
      </RtDbProvider>,
    );

    await act(async () => {
      fireEvent.click(screen.getByText("anon"));
    });
    await act(async () => {
      await pending;
    });

    const [url, init] = fetchSpy.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe("http://h:8300/auth/anonymous");
    expect(init.method).toBe("POST");
    expect(init.credentials).toBe("include");
    expect(JSON.parse(init.body as string)).toEqual({ db: "kanban" });
    expect(localStorage.getItem("rtdb-session-token")).toBe("anon-tok");
  });

  it("posts an explicit db override", async () => {
    const { client } = makeClient(true);
    const fetchSpy = vi.spyOn(globalThis, "fetch");
    fetchSpy.mockResolvedValueOnce(oauthResp({ token: "anon-tok" }));

    let pending: Promise<void> | undefined;
    render(
      <RtDbProvider client={client} authBaseUrl="http://h:8300">
        <AnonymousButton
          db="guest"
          onSignIn={(p) => {
            pending = p;
          }}
        />
      </RtDbProvider>,
    );

    await act(async () => {
      fireEvent.click(screen.getByText("anon"));
    });
    await act(async () => {
      await pending;
    });

    const init = fetchSpy.mock.calls[0]?.[1] as RequestInit;
    expect(JSON.parse(init.body as string)).toEqual({ db: "guest" });
  });

  it("posts the client's db in cookie mode without touching localStorage", async () => {
    const { client } = makeClient(false);
    const fetchSpy = vi.spyOn(globalThis, "fetch");
    fetchSpy.mockResolvedValueOnce(oauthResp({ ok: true }));

    let pending: Promise<void> | undefined;
    render(
      <RtDbProvider client={client} authBaseUrl="http://h:8300">
        <AnonymousButton
          onSignIn={(p) => {
            pending = p;
          }}
        />
      </RtDbProvider>,
    );

    await act(async () => {
      fireEvent.click(screen.getByText("anon"));
    });
    await act(async () => {
      await pending;
    });

    const init = fetchSpy.mock.calls[0]?.[1] as RequestInit;
    expect(JSON.parse(init.body as string)).toEqual({ db: "kanban" });
    // Cookie mode stores no script-readable credential (SEC-002).
    expect(localStorage.getItem("rtdb-session-token")).toBeNull();
  });
});

describe("usePaginatedQuery", () => {
  /** Returns the latest subscribe frame not yet responded to. */
  function nextPendingSub(
    socket: FakeSocket,
    delivered: Set<string>,
  ): { queryId: string; query: QueryJson } {
    const frame = socket
      .parsed()
      .find(
        (m) => m.type === "subscribe" && !delivered.has((m as { queryId: string }).queryId),
      ) as {
      queryId: string;
      query: QueryJson;
    };
    if (!frame) {
      throw new Error("no pending subscribe frame");
    }
    delivered.add(frame.queryId);
    return frame;
  }

  it("loads the first page then stitches the next via loadMore", async () => {
    const { client, sockets } = setup();
    const delivered = new Set<string>();

    render(
      <RtDbProvider client={client} authBaseUrl="http://h:8300">
        <PaginatedItemsView />
      </RtDbProvider>,
    );
    // First page is pending before the socket authenticates.
    expect(screen.getByText("loading:true")).toBeTruthy();

    await act(async () => {
      sockets[0].open();
      sockets[0].deliver({ type: "authOk", user: { kind: "user" } });
    });

    const sub1 = nextPendingSub(sockets[0], delivered);
    expect(sub1.query.paginate?.numItems).toBe(2);
    expect(sub1.query.paginate?.cursor).toBeUndefined();

    await act(async () => {
      sockets[0].deliver({
        type: "queryUpdate",
        queryId: sub1.queryId,
        result: { docs: [{ _id: "a" }, { _id: "b" }], nextCursor: "cur1" },
      });
    });
    expect(screen.getByText("count:2")).toBeTruthy();
    expect(screen.getByText("loading:false")).toBeTruthy();
    expect(screen.getByText("hasNext:true")).toBeTruthy();

    // loadMore subscribes page 2 at the returned cursor. The incremental
    // manager must NOT re-subscribe page 1, so only one new frame appears.
    await act(async () => {
      screen.getByText("more").click();
    });
    const sub2 = nextPendingSub(sockets[0], delivered);
    expect(sub2.query.paginate?.cursor).toBe("cur1");
    expect(sub2.query.paginate?.numItems).toBe(2);

    await act(async () => {
      sockets[0].deliver({
        type: "queryUpdate",
        queryId: sub2.queryId,
        result: { docs: [{ _id: "c" }] }, // no nextCursor -> last page
      });
    });
    expect(screen.getByText("count:3")).toBeTruthy();
    expect(screen.getByText("hasNext:false")).toBeTruthy();
    expect(screen.getByText("loading:false")).toBeTruthy();

    // loadMore on the last page is a no-op (no new subscribe).
    const before = sockets[0].parsed().filter((m) => m.type === "subscribe").length;
    await act(async () => {
      screen.getByText("more").click();
    });
    const after = sockets[0].parsed().filter((m) => m.type === "subscribe").length;
    expect(after).toBe(before);
  });

  it("does not subscribe when enabled is false", async () => {
    const { client, sockets } = setup();
    render(
      <RtDbProvider client={client} authBaseUrl="http://h:8300">
        <PaginatedDisabledView />
      </RtDbProvider>,
    );
    await act(async () => {
      sockets[0].open();
      sockets[0].deliver({ type: "authOk", user: { kind: "user" } });
    });
    expect(screen.getByText("count:0")).toBeTruthy();
    expect(sockets[0].parsed().some((m) => m.type === "subscribe")).toBe(false);
  });

  it("refetch drops deeper pages and re-subscribes the first page", async () => {
    const { client, sockets } = setup();
    const delivered = new Set<string>();
    render(
      <RtDbProvider client={client} authBaseUrl="http://h:8300">
        <PaginatedRefetchView />
      </RtDbProvider>,
    );
    await act(async () => {
      sockets[0].open();
      sockets[0].deliver({ type: "authOk", user: { kind: "user" } });
    });

    const sub1 = nextPendingSub(sockets[0], delivered);
    await act(async () => {
      sockets[0].deliver({
        type: "queryUpdate",
        queryId: sub1.queryId,
        result: { docs: [{ _id: "a" }, { _id: "b" }], nextCursor: "cur1" },
      });
    });
    await act(async () => {
      screen.getByText("more").click();
    });
    const sub2 = nextPendingSub(sockets[0], delivered);
    await act(async () => {
      sockets[0].deliver({
        type: "queryUpdate",
        queryId: sub2.queryId,
        result: { docs: [{ _id: "c" }] },
      });
    });
    expect(screen.getByText("count:3")).toBeTruthy();

    // refetch resets to the first page; deeper pages are dropped.
    await act(async () => {
      screen.getByText("refetch").click();
    });
    expect(screen.getByText("count:0")).toBeTruthy();
    const subRefetch = nextPendingSub(sockets[0], delivered);
    await act(async () => {
      sockets[0].deliver({
        type: "queryUpdate",
        queryId: subRefetch.queryId,
        result: { docs: [{ _id: "a2" }, { _id: "b2" }] },
      });
    });
    expect(screen.getByText("count:2")).toBeTruthy();
  });
});

async function renderPages() {
  const { client, sockets } = setup();
  const view = renderHook(
    (props: { table: string }) =>
      usePaginatedQuery<{ _id: string }>(() => ({ table: props.table }), { pageSize: 2 }),
    { wrapper: wrapperFor(client), initialProps: { table: "items" } },
  );
  await act(async () => {
    sockets[0].open();
    sockets[0].deliver({ type: "authOk", user: { kind: "user" } });
  });
  const socket = sockets[0];
  // a refused subscription ends without an unsubscribe frame
  const refused = new Set<string>();
  const live = () => {
    const open = new Map<string, string | undefined>();
    for (const m of socket.parsed()) {
      if (m.type === "subscribe") open.set(m.queryId, m.query.paginate?.cursor);
      if (m.type === "unsubscribe") open.delete(m.queryId);
    }
    for (const queryId of refused) open.delete(queryId);
    return open;
  };
  const idAt = (cursor: string | undefined) => {
    const hit = [...live()].find(([, c]) => c === cursor);
    if (!hit) throw new Error(`no live subscription at cursor ${cursor}`);
    return hit[0];
  };
  const page = async (cursor: string | undefined, ids: string[], nextCursor?: string) => {
    const queryId = idAt(cursor);
    await act(async () => {
      socket.deliver({
        type: "queryUpdate",
        queryId,
        result: { docs: ids.map((_id) => ({ _id })), ...(nextCursor ? { nextCursor } : {}) },
      });
    });
  };
  const refuse = async (cursor: string | undefined) => {
    const queryId = idAt(cursor);
    refused.add(queryId);
    await act(async () => {
      socket.deliver({
        type: "subscribeErr",
        queryId,
        error: { code: "BAD_REQUEST", message: "index 'nope' not found" },
      });
    });
  };
  const frames = () => socket.parsed().filter((m) => m.type.endsWith("subscribe")).length;
  return {
    ...view,
    page,
    refuse,
    frames,
    cursors: () => [...live().values()],
    ids: () => view.result.current.data.map((d) => d._id),
    more: () => act(() => view.result.current.loadMore()),
  };
}

async function threePages() {
  const h = await renderPages();
  await h.page(undefined, ["10", "20"], "a20");
  await h.more();
  await h.page("a20", ["30", "40"], "a40");
  await h.more();
  await h.page("a40", ["50", "60"], "a60");
  return h;
}

describe("usePaginatedQuery re-anchors following pages", () => {
  it("moves later pages after an insert into page 1", async () => {
    const h = await threePages();
    await h.page(undefined, ["05", "10"], "a10");
    // old rows stay on screen while the new subscription is pending
    expect(h.ids()).toEqual(["05", "10", "30", "40", "50", "60"]);
    expect(h.result.current.loading).toBe(false);
    await h.page("a10", ["20", "30"], "a30");
    await h.page("a30", ["40", "50"], "a50");
    expect(h.ids()).toEqual(["05", "10", "20", "30", "40", "50"]);
    expect(h.cursors().sort()).toEqual([undefined, "a10", "a30"].sort());
  });

  it("moves later pages after a delete in page 1", async () => {
    const h = await threePages();
    await h.page(undefined, ["20", "30"], "a30");
    expect(h.result.current.loading).toBe(false);
    await h.page("a30", ["40", "50"], "a50");
    await h.page("a50", ["60"]);
    expect(h.ids()).toEqual(["20", "30", "40", "50", "60"]);
    expect(h.result.current.hasNextPage).toBe(false);
  });

  it("follows a page that moves onto a cursor a later page still holds", async () => {
    const h = await threePages();
    await h.page(undefined, ["30", "40"], "a40");
    await h.page("a40", ["50", "60"], "a60");
    await h.page("a60", ["70"]);
    expect(h.ids()).toEqual(["30", "40", "50", "60", "70"]);
  });

  it("drops the following pages when page 1 no longer has a next cursor", async () => {
    const h = await threePages();
    await h.page(undefined, ["10"]);
    expect(h.ids()).toEqual(["10"]);
    expect(h.result.current.hasNextPage).toBe(false);
    expect(h.result.current.loading).toBe(false);
    expect(h.cursors()).toEqual([undefined]);
  });

  it("does not resubscribe when the last row of a page stays", async () => {
    const h = await threePages();
    const before = h.frames();
    await h.page(undefined, ["15", "20"], "a20");
    expect(h.ids()).toEqual(["15", "20", "30", "40", "50", "60"]);
    expect(h.frames()).toBe(before);
  });
});

describe("usePaginatedQuery errors", () => {
  it("reports a refused first page and stops loading", async () => {
    const h = await renderPages();
    await h.refuse(undefined);
    expect(h.result.current.error?.message).toContain("not found");
    expect(h.result.current.loading).toBe(false);
  });

  it("keeps delivered rows when a later page is refused", async () => {
    const h = await renderPages();
    await h.page(undefined, ["10", "20"], "a20");
    await h.more();
    await h.refuse("a20");
    expect(h.ids()).toEqual(["10", "20"]);
    expect(h.result.current.error?.message).toContain("not found");
    expect(h.result.current.loading).toBe(false);
  });

  it("clears the error on refetch and on a change of query", async () => {
    const h = await renderPages();
    await h.refuse(undefined);
    await act(() => h.result.current.refetch());
    expect(h.result.current.error).toBeNull();
    expect(h.result.current.loading).toBe(true);
    await h.refuse(undefined);
    await act(async () => h.rerender({ table: "other" }));
    expect(h.result.current.error).toBeNull();
    await h.page(undefined, ["1"]);
    expect(h.ids()).toEqual(["1"]);
  });
});

describe("usePaginatedQuery enabled", () => {
  it("subscribes again after being disabled, without the old error", async () => {
    const { client, sockets } = setup();
    const view = renderHook(
      ({ enabled }: { enabled: boolean }) =>
        usePaginatedQuery(() => ({ table: "items" }), { enabled }),
      { wrapper: wrapperFor(client), initialProps: { enabled: true } },
    );
    await act(async () => {
      sockets[0].open();
      sockets[0].deliver({ type: "authOk", user: { kind: "user" } });
    });
    const subs = () => sockets[0].parsed().filter((m) => m.type === "subscribe");
    await act(async () => {
      sockets[0].deliver({
        type: "subscribeErr",
        queryId: subs()[0].queryId,
        error: { code: "BAD_REQUEST", message: "nope" },
      });
    });
    expect(view.result.current.error).not.toBeNull();
    await act(async () => view.rerender({ enabled: false }));
    expect(view.result.current.error).toBeNull();
    await act(async () => view.rerender({ enabled: true }));
    expect(subs()).toHaveLength(2);
    expect(view.result.current.loading).toBe(true);
  });
});

describe("a result is shown only under what it was subscribed for", () => {
  it("useQuery never commits the previous query's rows", async () => {
    const { client, sockets } = setup();
    const seen: string[] = [];
    const view = renderHook(
      ({ table }: { table: string }) => {
        const rows = useQuery<string[]>(
          table === "skip" ? "skip" : ({ json: { table } } as RtQuery<string[]>),
        );
        useLayoutEffect(() => {
          seen.push(`${table}:${rows?.join() ?? "-"}`);
        });
        return rows;
      },
      { wrapper: wrapperFor(client), initialProps: { table: "a" } },
    );
    await act(async () => {
      sockets[0].open();
      sockets[0].deliver({ type: "authOk", user: { kind: "user" } });
    });
    const answer = async (table: string) => {
      const sub = sockets[0]
        .parsed()
        .reverse()
        .find((m) => m.type === "subscribe" && m.query.table === table);
      await act(async () => {
        sockets[0].deliver({ type: "queryUpdate", queryId: sub.queryId, result: [table] });
      });
    };
    await answer("a");
    await act(async () => view.rerender({ table: "b" }));
    await answer("b");
    await act(async () => view.rerender({ table: "skip" }));
    expect(view.result.current).toBeUndefined();
    expect(seen).toContain("a:a");
    expect(seen).toContain("b:b");
    expect(seen.filter((s) => !["a:-", "a:a", "b:-", "b:b", "skip:-"].includes(s))).toEqual([]);
  });

  it("usePresence never commits the previous room's members", async () => {
    const { client, sockets } = setup();
    const seen: string[] = [];
    const view = renderHook(
      ({ room }: { room: string }) => {
        const { members } = usePresence(room);
        useLayoutEffect(() => {
          seen.push(`${room}:${members.length}`);
        });
        return members;
      },
      { wrapper: wrapperFor(client), initialProps: { room: "a" } },
    );
    await act(async () => {
      sockets[0].open();
      sockets[0].deliver({ type: "authOk", user: { kind: "user" } });
    });
    const empty = view.result.current;
    await act(async () => {
      sockets[0].deliver({ type: "presenceSnapshot", room: "a", members: [{ user: "u" }] });
    });
    expect(view.result.current).toHaveLength(1);
    await act(async () => view.rerender({ room: "b" }));
    expect(seen).not.toContain("b:1");
    expect(view.result.current).toBe(empty);
  });
});

describe("useConnectionState", () => {
  it("tracks the idle → connecting → connected transitions", async () => {
    const { client, sockets } = setup();
    render(
      <RtDbProvider client={client} authBaseUrl="http://h:8300">
        <ConnectionStateView />
      </RtDbProvider>,
    );
    // Before the socket opens the client is not yet connected.
    expect(screen.getByText(/^conn:/).textContent).not.toBe("conn:connected");
    await act(async () => {
      sockets[0].open();
      sockets[0].deliver({ type: "authOk", user: { kind: "user" } });
    });
    expect(screen.getByText("conn:connected")).toBeTruthy();
  });
});
