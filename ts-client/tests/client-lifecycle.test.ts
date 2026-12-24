import { describe, expect, it } from "vitest";
import { RtDbClient, type WebSocketLike } from "../src/client.js";
import { InMemoryRtDbClient } from "../src/in_memory/store.js";

const authOk = { type: "authOk", user: { kind: "machine", email: null, name: null } };
const unauthorized = { type: "authErr", error: { code: "UNAUTHORIZED", message: "no" } };
const tick = () => new Promise((r) => setTimeout(r, 5));

/** close() reports asynchronously, as a real WebSocket does. */
class AsyncSocket implements WebSocketLike {
  onopen: (() => void) | null = null;
  onmessage: ((ev: { data: unknown }) => void) | null = null;
  onclose: ((ev: { code: number; reason: string }) => void) | null = null;
  onerror: (() => void) | null = null;
  sent: Array<{ type: string; token?: string }> = [];
  opened = false;
  closed = false;
  constructor(private readonly peerCode?: number) {}
  send(d: string) {
    this.sent.push(JSON.parse(d));
  }
  close(code = 1000) {
    if (this.closed) return;
    this.closed = true;
    // Closing before the upgrade completes reports 1006.
    const reported = this.opened ? (this.peerCode ?? code) : 1006;
    queueMicrotask(() => this.onclose?.({ code: reported, reason: "" }));
  }
  open() {
    this.opened = true;
    this.onopen?.();
  }
  drop(code: number) {
    this.closed = true;
    this.onclose?.({ code, reason: "" });
  }
  deliver(m: unknown) {
    this.onmessage?.({ data: JSON.stringify(m) });
  }
}

function make(opts: Record<string, unknown> = {}, peerCode?: number) {
  const sockets: AsyncSocket[] = [];
  const timers = new Map<number, () => void>();
  let id = 0;
  const client = new RtDbClient({
    url: "ws://h",
    db: "d",
    getToken: () => "tok",
    webSocketFactory: () => {
      const s = new AsyncSocket(peerCode);
      sockets.push(s);
      return s;
    },
    heartbeatMs: 0,
    random: () => 0.5,
    setTimeoutImpl: (fn: () => void) => {
      timers.set(++id, fn);
      return id as unknown as ReturnType<typeof setTimeout>;
    },
    clearTimeoutImpl: (h: unknown) => {
      timers.delete(h as number);
    },
    ...opts,
  } as ConstructorParameters<typeof RtDbClient>[0]);
  const runTimers = () => {
    const due = [...timers.entries()];
    for (const [k, fn] of due) {
      if (timers.delete(k)) fn();
    }
  };
  return { client, sockets, timers, runTimers };
}

describe("round-7 client lifecycle", () => {
  it("F6: a silent handshake hits a deadline, closes and redials", async () => {
    const delays: number[] = [];
    const timers: Array<() => void> = [];
    const { client, sockets } = make({
      setTimeoutImpl: (fn: () => void, ms: number) => {
        delays.push(ms);
        timers.push(fn);
        return timers.length as unknown as ReturnType<typeof setTimeout>;
      },
      clearTimeoutImpl: () => {},
    });
    client.connect();
    sockets[0].open();
    expect(delays).toEqual([15_000]);
    timers[0](); // the deadline
    expect(sockets[0].closed).toBe(true);
    timers[1](); // the backoff redial
    expect(sockets.length).toBe(2);
  });

  it("F6: a completed handshake disarms the deadline", () => {
    const { client, sockets, timers } = make();
    client.connect();
    sockets[0].open();
    sockets[0].deliver(authOk);
    expect(timers.size).toBe(0);
  });

  it("F7: connect() after a null getToken asks getToken again", () => {
    let stored: string | null = null;
    const { client, sockets } = make({ getToken: () => stored });
    client.connect();
    expect(client.getConnectionState()).toBe("idle");
    stored = "fresh";
    client.connect();
    expect(sockets.length).toBe(1);
  });

  it("F7: connect() after a credential rejection uses the rotated token", async () => {
    let stored = "old";
    const { client, sockets } = make({ getToken: () => stored });
    client.connect();
    sockets[0].open();
    sockets[0].deliver(unauthorized);
    await tick();
    expect(client.getConnectionState()).toBe("idle");
    stored = "new";
    client.connect();
    sockets[1].open();
    expect(sockets[1].sent[0].token).toBe("new");
  });

  it("F7: a getToken() that rejects on a redial keeps reconnecting with the last token", async () => {
    let calls = 0;
    const { client, sockets, runTimers } = make({
      getToken: () =>
        ++calls === 1 ? Promise.resolve("tok") : Promise.reject(new Error("offline")),
    });
    client.connect();
    await tick();
    sockets[0].open();
    sockets[0].deliver(authOk);
    sockets[0].drop(1006);
    runTimers();
    await tick();
    expect(sockets.length).toBe(2);
    sockets[1].open();
    expect(sockets[1].sent[0].token).toBe("tok");
  });

  it("F17: the connection state leaves 'connected' when the socket drops", () => {
    const { client, sockets } = make();
    client.connect();
    sockets[0].open();
    sockets[0].deliver(authOk);
    sockets[0].drop(1006);
    expect(client.getConnectionState()).toBe("reconnecting");
  });

  it("F17: connect() during backoff dials at once", () => {
    const { client, sockets } = make();
    client.connect();
    sockets[0].open();
    sockets[0].deliver(authOk);
    sockets[0].drop(1006);
    client.connect();
    expect(sockets.length).toBe(2);
  });

  it("F8: connect() inside the unreachable callback is not torn down by a stale timer", async () => {
    const { client, sockets, runTimers } = make({ authUnreachableAfterAttempts: 2 });
    let once = false;
    client.onAuthChange((state) => {
      if (state === "unreachable" && !once) {
        once = true;
        client.connect();
      }
    });
    client.connect();
    sockets[0].drop(1006);
    runTimers();
    sockets[1].drop(1006);
    expect(sockets.length).toBe(3);
    sockets[2].open();
    sockets[2].deliver(authOk);
    runTimers();
    await tick();
    expect(sockets.length).toBe(3);
    expect(sockets[2].closed).toBe(false);
  });

  it("F8: connect() inside the reconnecting callback is not torn down by a stale timer", () => {
    const { client, sockets, runTimers } = make();
    let once = false;
    client.onConnectionChange((state) => {
      if (state === "reconnecting" && !once) {
        once = true;
        client.connect();
      }
    });
    client.connect();
    sockets[0].open();
    sockets[0].deliver(authOk);
    sockets[0].drop(1006);
    expect(sockets.length).toBe(2);
    sockets[1].open();
    sockets[1].deliver(authOk);
    runTimers();
    expect(sockets.length).toBe(2);
    expect(sockets[1].closed).toBe(false);
  });

  it("F20: setToken() inside the unauthenticated callback keeps its new socket", async () => {
    const { client, sockets } = make();
    let done = false;
    client.onAuthChange((s) => {
      if (s === "unauthenticated" && !done) {
        done = true;
        client.setToken("fresh");
      }
    });
    client.connect();
    sockets[0].open();
    sockets[0].deliver(unauthorized);
    await tick();
    expect(sockets.length).toBe(2);
    expect(sockets[1].closed).toBe(false);
    expect(client.getConnectionState()).toBe("connecting");
  });

  it("F16: authErr UNAUTHORIZED stays terminal when the close code is lost (1006)", async () => {
    const { client, sockets, runTimers } = make({}, 1006);
    client.connect();
    sockets[0].open();
    sockets[0].deliver(unauthorized);
    await tick();
    runTimers();
    expect(sockets.length).toBe(1);
    expect(client.getConnectionState()).toBe("idle");
    expect(client.getAuthState()).toBe("unauthenticated");
  });

  it.each(["authErr frame", "bare 4401 close"])(
    "F12: calls queued before a credential rejection (%s) are rejected, never resent",
    async (how) => {
      for (const offlineQueue of [false, true]) {
        const { client, sockets } = make({ getToken: undefined, offlineQueue }); // cookie mode
        client.connect();
        const outcomes: string[] = [];
        const track = (p: Promise<unknown>) =>
          p.then(
            () => outcomes.push("resolved"),
            () => outcomes.push("rejected"),
          );
        track(client.mutate({ steps: [] }));
        track(client.listSchedules());
        track(client.listWorkflows());
        sockets[0].open();
        if (how === "authErr frame") {
          sockets[0].deliver(unauthorized);
        } else {
          sockets[0].drop(4401);
        }
        await tick();
        expect(outcomes).toEqual(["rejected", "rejected", "rejected"]);
        client.connect();
        sockets[1].open();
        sockets[1].deliver(authOk);
        expect(sockets[1].sent.map((f) => f.type)).toEqual(["auth"]);
      }
    },
  );
});

describe("round-7 in-memory idempotency", () => {
  const start = (retry?: object) =>
    ({
      steps: [
        {
          op: "startWorkflow",
          spec: { name: "w", steps: [{ txn: { steps: [] }, ...(retry ? { retry } : {}) }] },
        },
      ],
    }) as never;
  const full = { maxAttempts: 2, initialRetryMs: 1000, maxRetryMs: 60000 };

  it("F19: omitted retry delays fingerprint like the explicit defaults", async () => {
    const db = new InMemoryRtDbClient();
    const first = await db.mutate(start({ maxAttempts: 2 }), { idempotencyKey: "k" });
    await expect(db.mutate(start(full), { idempotencyKey: "k" })).resolves.toEqual(first);
  });

  it("F19: the defaults are filled inside nested schedule and workflow txns", async () => {
    const db = new InMemoryRtDbClient();
    const nested = (retry: object) =>
      ({
        steps: [
          {
            op: "startWorkflow",
            spec: {
              name: "outer",
              steps: [
                { txn: { steps: [{ op: "schedule", when: { afterMs: 1 }, txn: start(retry) }] } },
              ],
            },
          },
        ],
      }) as never;
    await db.mutate(nested({ maxAttempts: 2 }), { idempotencyKey: "k" });
    await db.mutate(nested(full), { idempotencyKey: "k" });
  });

  it("F19: a wholly omitted retry stays distinct from an explicit policy, as on the server", async () => {
    const db = new InMemoryRtDbClient();
    await db.mutate(start(), { idempotencyKey: "k" });
    await expect(
      db.mutate(start({ maxAttempts: 3, initialRetryMs: 1000, maxRetryMs: 60000 }), {
        idempotencyKey: "k",
      }),
    ).rejects.toMatchObject({ code: "IDEMPOTENCY_MISMATCH" });
  });

  it("an empty idempotency key is no key", async () => {
    const db = new InMemoryRtDbClient();
    await db.mutate(start({ maxAttempts: 2 }), { idempotencyKey: "" });
    await db.mutate(start({ maxAttempts: 4 }), { idempotencyKey: "" });
  });
});

describe("round-7 offline queue keys", () => {
  it.each([
    [true, /^off-/],
    [false, undefined],
  ] as const)(
    "OQKEY: an empty idempotency key is no key (offlineQueue: %s)",
    (offlineQueue, key) => {
      for (const opts of [{ idempotencyKey: "" }, { mutId: "" }]) {
        const { client, sockets } = make({ offlineQueue });
        client.connect();
        client.mutate({ steps: [] }, opts).catch(() => {});
        sockets[0].open();
        sockets[0].deliver(authOk);
        const frame = sockets[0].sent[1] as { type: string; idempotencyKey?: string };
        expect(frame.type).toBe("mutate");
        if (key) {
          expect(frame.idempotencyKey).toMatch(key);
        } else {
          expect(frame).not.toHaveProperty("idempotencyKey");
        }
      }
    },
  );
});

describe("round-7 getToken failures", () => {
  it("F7: a getToken() that throws on a redial keeps reconnecting with the last token", () => {
    let calls = 0;
    const { client, sockets, runTimers } = make({
      getToken: () => {
        if (++calls > 1) {
          throw new Error("storage denied");
        }
        return "tok";
      },
    });
    client.connect();
    sockets[0].open();
    sockets[0].deliver(authOk);
    sockets[0].drop(1006);
    runTimers();
    expect(sockets.length).toBe(2);
    sockets[1].open();
    expect(sockets[1].sent[0].token).toBe("tok");
  });
});

describe("handshake deadline covers getToken", () => {
  interface Pending {
    resolve: (token: string | null) => void;
    reject: (err: Error) => void;
  }
  const flush = async () => {
    for (let i = 0; i < 5; i++) await Promise.resolve();
  };
  function deferred(opts: Record<string, unknown> = {}) {
    const calls: Pending[] = [];
    const h = make({
      getToken: () =>
        new Promise<string | null>((resolve, reject) => {
          calls.push({ resolve, reject });
        }),
      ...opts,
    });
    return { ...h, calls };
  }

  it("a getToken() that never settles fails the attempt and retries", () => {
    const { client, sockets, timers, runTimers, calls } = deferred();
    client.connect();
    expect(timers.size).toBe(1);
    runTimers(); // deadline
    expect(client.getConnectionState()).toBe("reconnecting");
    expect(client.getAuthState()).toBe("authenticating");
    expect(sockets.length).toBe(0);
    runTimers(); // backoff redial
    expect(calls.length).toBe(2);
    expect(timers.size).toBe(1);
    client.close();
  });

  it("a redial whose getToken() never settles is bounded too", async () => {
    const { client, sockets, runTimers, calls } = deferred();
    client.connect();
    calls[0].resolve("a");
    await flush();
    sockets[0].open();
    sockets[0].deliver(authOk);
    sockets[0].drop(1006);
    runTimers(); // backoff redial
    runTimers(); // deadline
    runTimers(); // next redial
    expect(calls.length).toBe(3);
    expect(sockets.length).toBe(1);
    client.close();
  });

  it("a token resolving after the deadline, during backoff, opens no socket", async () => {
    const { client, sockets, timers, calls } = deferred();
    client.connect();
    const [key, deadline] = [...timers.entries()][0];
    timers.delete(key);
    deadline();
    calls[0].resolve("late");
    await flush();
    expect(sockets.length).toBe(0);
    expect(client.getConnectionState()).toBe("reconnecting");
    expect(timers.size).toBe(1);
    client.close();
  });

  it("a token resolving after the deadline does not affect the newer attempt", async () => {
    const { client, sockets, timers, runTimers, calls } = deferred();
    client.connect();
    runTimers();
    runTimers();
    calls[1].resolve("new");
    await flush();
    calls[0].resolve("old");
    await flush();
    expect(sockets.length).toBe(1);
    sockets[0].open();
    expect(sockets[0].sent[0].token).toBe("new");
    expect(timers.size).toBe(1);
    client.close();
  });

  it("a token rejecting after the deadline is ignored", async () => {
    const { client, sockets, timers, runTimers, calls } = deferred();
    client.connect();
    runTimers();
    calls[0].reject(new Error("late"));
    await flush();
    expect(sockets.length).toBe(0);
    expect(client.getConnectionState()).toBe("reconnecting");
    expect(timers.size).toBe(1);
    client.close();
  });

  it("close() while getToken() is pending leaves no timer", async () => {
    const { client, sockets, timers, calls } = deferred();
    client.connect();
    client.close();
    expect(timers.size).toBe(0);
    calls[0].resolve("late");
    await flush();
    expect(sockets.length).toBe(0);
    expect(client.getConnectionState()).toBe("closed");
  });

  it("an async null token lands idle with no timer", async () => {
    const { client, timers, calls } = deferred();
    client.connect();
    calls[0].resolve(null);
    await flush();
    expect(client.getConnectionState()).toBe("idle");
    expect(timers.size).toBe(0);
  });

  it("a rejected first getToken() lands idle with no timer", async () => {
    const { client, timers, calls } = deferred();
    client.connect();
    calls[0].reject(new Error("no"));
    await flush();
    expect(client.getConnectionState()).toBe("idle");
    expect(timers.size).toBe(0);
  });

  it("a token that settles in time keeps one deadline over the handshake", async () => {
    const { client, sockets, timers, runTimers, calls } = deferred();
    client.connect();
    calls[0].resolve("a");
    await flush();
    expect(timers.size).toBe(1);
    sockets[0].open();
    runTimers();
    expect(sockets[0].closed).toBe(true);
    expect(client.getConnectionState()).toBe("reconnecting");
    client.close();
  });

  it("repeated getToken() timeouts surface unreachable", () => {
    const { client, runTimers } = deferred({ authUnreachableAfterAttempts: 2 });
    client.connect();
    runTimers(); // deadline 1
    runTimers(); // redial
    runTimers(); // deadline 2
    expect(client.getAuthState()).toBe("unreachable");
    client.close();
  });
});
