/** Regression tests for the adversarial round 8 TypeScript client findings. */
import { describe, expect, it } from "vitest";
import { RtDbClient, type WebSocketLike } from "../src/client.js";

const authOk = { type: "authOk", user: { kind: "machine", email: null, name: null } };
type Frame = Record<string, any>;

/** A socket whose peer enforces the server's 200-frames-per-10-s limit. */
class Sock implements WebSocketLike {
  onopen: (() => void) | null = null;
  onmessage: ((ev: { data: unknown }) => void) | null = null;
  onclose: ((ev: { code: number; reason: string }) => void) | null = null;
  onerror: (() => void) | null = null;
  sent: Frame[] = [];
  dead = false;
  private arrivals: number[] = [];
  constructor(private readonly clock: () => number) {}
  send(d: string) {
    if (this.dead) return;
    const now = this.clock();
    this.arrivals = this.arrivals.filter((t) => now - t < 10_000);
    if (this.arrivals.length >= 200) {
      this.drop(4400);
      return;
    }
    this.arrivals.push(now);
    this.sent.push(JSON.parse(d));
  }
  close() {
    this.dead = true;
  }
  drop(code = 1006) {
    this.dead = true;
    this.onclose?.({ code, reason: "" });
  }
  deliver(m: unknown) {
    this.onmessage?.({ data: JSON.stringify(m) });
  }
  auth() {
    this.onopen?.();
    this.deliver(authOk);
  }
  of(type: string) {
    return this.sent.filter((f) => f.type === type);
  }
}

function make(opts: Record<string, unknown> = {}) {
  let now = 0;
  let id = 0;
  const timers = new Map<number, { at: number; fn: () => void }>();
  const delays: number[] = [];
  const sockets: Sock[] = [];
  const client = new RtDbClient({
    url: "ws://h",
    db: "d",
    getToken: () => "tok",
    webSocketFactory: () => {
      const s = new Sock(() => now);
      sockets.push(s);
      return s;
    },
    heartbeatMs: 0,
    random: () => 1,
    now: () => now,
    setTimeoutImpl: (fn: () => void, ms: number) => {
      delays.push(ms);
      timers.set(++id, { at: now + ms, fn });
      return id as unknown as ReturnType<typeof setTimeout>;
    },
    clearTimeoutImpl: (h: unknown) => {
      timers.delete(h as number);
    },
    ...opts,
  } as ConstructorParameters<typeof RtDbClient>[0]);
  const advance = (ms: number) => {
    const end = now + ms;
    for (;;) {
      const next = [...timers].sort((a, b) => a[1].at - b[1].at)[0];
      if (!next || next[1].at > end) break;
      timers.delete(next[0]);
      now = next[1].at;
      next[1].fn();
    }
    now = end;
  };
  const up = () => {
    client.connect();
    const s = sockets.at(-1) as Sock;
    s.auth();
    return s;
  };
  return { client, sockets, timers, delays, advance, up };
}

const q = (n: number | string) => ({ json: { table: "items", index: `i${n}`, eq: [] } });
const insert = (v: unknown) => ({ steps: [{ op: "insert", table: "items", doc: { v } }] }) as any;

describe("C1: post-auth replay is paced", () => {
  it("replays 250 subscriptions on one surviving session", () => {
    const { client, sockets, advance, up } = make({ heartbeatMs: 4_000 });
    const first = up();
    for (let i = 0; i < 250; i++) {
      client.subscribe(q(i), () => {});
      if (i % 100 === 99) advance(10_000);
      first.deliver({ type: "pong" });
    }
    first.drop();
    advance(1_000);
    const s = sockets.at(-1) as Sock;
    s.auth();
    void client.mutate(insert(1)).catch(() => {});
    void client.schedule(insert(2), { type: "afterMs", ms: 1 } as any).catch(() => {});
    void client.mutate(insert(3)).catch(() => {});
    expect(s.of("subscribe").length).toBeLessThanOrEqual(150);
    for (let i = 0; i < 8; i++) {
      advance(4_000);
      s.deliver({ type: "pong" });
    }
    expect(s.dead).toBe(false);
    expect(sockets.length).toBe(2);
    expect(s.of("subscribe").length).toBe(250);
    expect(s.of("ping").length).toBeGreaterThan(0);
    // Calls made during the replay follow it, in call order.
    const calls = s.sent.filter((f) => f.type === "mutate" || f.type === "schedule");
    expect(calls.map((f) => f.type)).toEqual(["mutate", "schedule", "mutate"]);
    expect(s.sent.indexOf(calls[0] as Frame)).toBeGreaterThan(250);
  });
});

describe("C2: a frame over 64 KiB is refused locally", () => {
  const big = "é".repeat(40_000); // 80 KB of UTF-8 in 40k UTF-16 units
  const bad = expect.objectContaining({ code: "BAD_REQUEST" });

  it("rejects calls without queueing them, offline included", async () => {
    const { client, up } = make({ offlineQueue: true });
    const s = up();
    await expect(client.mutate(insert(big))).rejects.toEqual(bad);
    await expect(client.schedule(insert(big), { type: "afterMs", ms: 1 } as any)).rejects.toEqual(
      bad,
    );
    await expect(client.signalWorkflow("w", "go", big)).rejects.toEqual(bad);
    s.drop();
    await expect(client.mutate(insert(big))).rejects.toEqual(bad);
    expect(client.getOfflineQueueStatus().depth).toBe(0);
    expect(s.sent.map((f) => f.type)).toEqual(["auth"]);
  });

  it("measures UTF-8 without TextEncoder, which older React Native lacks", async () => {
    const real = globalThis.TextEncoder;
    (globalThis as any).TextEncoder = undefined;
    try {
      const { client, up } = make();
      const s = up();
      void client.mutate(insert("ok")).catch(() => {});
      expect(s.of("mutate").length).toBe(1);
      for (const wide of ["é".repeat(40_000), "€".repeat(30_000), "😀".repeat(17_000)]) {
        await expect(client.mutate(insert(wide))).rejects.toEqual(bad);
      }
    } finally {
      globalThis.TextEncoder = real;
    }
  });

  it("throws from subscribe, presence and feed calls and registers nothing", () => {
    const { client, sockets, advance, up } = make();
    const s = up();
    client.presence("r", "ok");
    expect(() => client.subscribe(q(big), () => {})).toThrow("frame too large");
    expect(() => client.presence("huge", big)).toThrow("frame too large");
    expect(() => client.updatePresence("r", big)).toThrow("frame too large");
    expect(() => client.subscribeChanges({ tables: [big] }, () => {})).toThrow("frame too large");
    s.drop();
    advance(1_000);
    const next = sockets.at(-1) as Sock;
    next.auth();
    expect(next.sent.map((f) => f.type)).toEqual(["auth", "presence"]);
    expect(next.of("presence")[0]?.state).toBe("ok");
  });

  it("treats an auth frame that cannot fit as a rejected credential", () => {
    const { client, sockets, timers } = make({ getToken: () => "t".repeat(70_000) });
    client.connect();
    sockets[0]?.onopen?.();
    expect(sockets[0]?.sent).toEqual([]);
    expect(client.getConnectionState()).toBe("idle");
    expect(timers.size).toBe(0);
  });
});

const member = (id: string) => ({ connectionId: id, user: { kind: "user" }, state: null });
const snapshot = { type: "presenceSnapshot", room: "r", members: [member("a")] };
const delta = { type: "presenceDelta", room: "r", seq: 1, joined: [member("b")] };
const roomErr = (code: string) => ({
  type: "presenceErr",
  room: "r",
  error: { code, message: code },
});

describe("C3: presenceErr after the join is confirmed", () => {
  it("reports it and keeps folding deltas", () => {
    const { client, up } = make();
    const s = up();
    const seen: number[] = [];
    const errors: string[] = [];
    client.presence(
      "r",
      undefined,
      (m) => seen.push(m.length),
      (e) => errors.push(e.code),
    );
    s.deliver(snapshot);
    s.deliver(roomErr("RATE_LIMITED"));
    s.deliver(delta);
    expect(seen).toEqual([1, 2]);
    expect(errors).toEqual(["RATE_LIMITED"]);
  });

  it("ends a refused join and does not replay it", () => {
    const { client, sockets, advance, up } = make();
    const s = up();
    const errors: string[] = [];
    client.presence(
      "r",
      undefined,
      () => {},
      (e) => errors.push(e.code),
    );
    s.deliver(roomErr("FORBIDDEN"));
    expect(errors).toEqual(["FORBIDDEN"]);
    s.drop();
    advance(1_000);
    const next = sockets.at(-1) as Sock;
    next.auth();
    expect(next.of("presence")).toEqual([]);
  });
});

describe("C8: a second join without state", () => {
  it("keeps the published state, on the wire and for reconnects", () => {
    const { client, sockets, advance, up } = make();
    const s = up();
    client.presence("r");
    client.updatePresence("r", { cursor: 1 });
    client.presence("r");
    expect(s.of("presence").at(-1)?.state).toEqual({ cursor: 1 });
    s.drop();
    advance(1_000);
    const next = sockets.at(-1) as Sock;
    next.auth();
    expect(next.of("presence")[0]?.state).toEqual({ cursor: 1 });
  });
});

const subErr = (queryId: string, code: string) => ({
  type: "subscribeErr",
  queryId,
  error: { code, message: code },
});

describe("C4: subscribeErr", () => {
  it.each(["RATE_LIMITED", "INTERNAL", "OVERLOADED"])("retries %s with backoff", (code) => {
    const { client, advance, up } = make();
    const s = up();
    const errors: unknown[] = [];
    const values: unknown[] = [];
    client.subscribe(
      q(1),
      (v) => values.push(v),
      (e) => errors.push(e),
    );
    const { queryId } = s.of("subscribe")[0] as Frame;
    s.deliver(subErr(queryId, code));
    expect(s.of("subscribe").length).toBe(1);
    advance(500);
    expect(s.of("subscribe").length).toBe(2);
    s.deliver(subErr(queryId, code));
    advance(500);
    expect(s.of("subscribe").length).toBe(2);
    advance(500);
    expect(s.of("subscribe").length).toBe(3);
    s.deliver({ type: "queryUpdate", queryId, result: [1] });
    expect(values).toEqual([[1]]);
    expect(errors).toEqual([]);
  });

  it("hands any other code to onError and forgets the query", () => {
    const { client, up } = make();
    const s = up();
    const errors: string[] = [];
    client.subscribe(
      q(1),
      () => {},
      (e) => errors.push(e.code),
    );
    s.deliver(subErr((s.of("subscribe")[0] as Frame).queryId, "FORBIDDEN"));
    expect(errors).toEqual(["FORBIDDEN"]);
    client.subscribe(q(1), () => {});
    expect(s.of("subscribe").length).toBe(2);
  });

  it("drops a pending retry with the last listener", () => {
    const { client, timers, up } = make();
    const s = up();
    const off = client.subscribe(q(1), () => {});
    s.deliver(subErr((s.of("subscribe")[0] as Frame).queryId, "INTERNAL"));
    off();
    expect(timers.size).toBe(0);
  });
});

describe("C5: backoff resets only after a stable session", () => {
  it("grows against an accept-then-drop server, then resets after 5 s", () => {
    const { client, sockets, delays, advance, up } = make();
    let s = up();
    for (let i = 0; i < 4; i++) {
      delays.length = 0;
      s.drop();
      expect(delays).toEqual([500 * 2 ** i]);
      advance(500 * 2 ** i);
      s = sockets.at(-1) as Sock;
      s.auth();
    }
    advance(5_000);
    delays.length = 0;
    s.drop();
    expect(delays).toEqual([500]);
    client.close();
  });
});

describe("C10: a callback that moves on during authOk", () => {
  it("close() on 'connected' leaves the client unauthenticated", () => {
    const { client, timers, up } = make({ heartbeatMs: 1_000 });
    client.onConnectionChange((state) => {
      if (state === "connected") client.close();
    });
    up();
    expect(client.getConnectionState()).toBe("closed");
    expect(client.getAuthState()).toBe("unauthenticated");
    expect(client.getUser()).toBeNull();
    expect(timers.size).toBe(0);
  });

  it("setToken() on 'connected' sends nothing before the new socket authenticates", () => {
    const { client, sockets, up } = make();
    client.subscribe(q(1), () => {});
    client.onConnectionChange((state) => {
      if (state === "connected" && sockets.length === 1) client.setToken("next");
    });
    up();
    expect(sockets[1]?.sent).toEqual([]);
    expect(client.getAuthState()).toBe("authenticating");
  });
});

describe("C11: a throwing listener", () => {
  it("does not stop reconnection", () => {
    const { client, sockets, advance, up } = make();
    client.onConnectionChange((state) => {
      if (state === "reconnecting") throw new Error("ui bug");
    });
    client.onAuthChange((state) => {
      if (state === "authenticating") throw new Error("ui bug");
    });
    const s = up();
    s.drop();
    advance(500);
    expect(sockets.length).toBe(2);
  });
});

describe("C12: an unrecognised step result", () => {
  it("rejects the mutation", async () => {
    const { client, up } = make();
    const s = up();
    const pending = client.mutate(insert(1));
    const settled = expect(pending).rejects.toMatchObject({ code: "INTERNAL" });
    const { mutId } = s.of("mutate")[0] as Frame;
    try {
      s.deliver({ type: "mutateOk", mutId, results: [{ fromTheFuture: true }] });
    } catch {
      // unfixed code throws out of onmessage and leaves `pending` open
    }
    client.close();
    await settled;
  }, 1_000);
});

describe("C13: an unsubscribe function called twice", () => {
  it("leaves a later subscription alone", () => {
    const { client, up } = make();
    const s = up();
    const values: unknown[] = [];
    const cb = (v: unknown) => values.push(v);
    const off = client.subscribe(q(1), cb);
    off();
    client.subscribe(q(1), cb);
    off();
    s.deliver({ type: "queryUpdate", queryId: s.of("subscribe")[1]?.queryId, result: [1] });
    expect(values).toEqual([[1]]);
  });
});

describe("C14: close() and change feeds", () => {
  it("ends a parked iterator", async () => {
    const { client, up } = make();
    up();
    const parked = client.changes().next();
    client.close();
    await expect(parked).resolves.toEqual({ value: undefined, done: true });
  }, 1_000);

  it("ends an iterator opened on a closed client", async () => {
    const { client } = make();
    client.close();
    await expect(client.changes().next()).resolves.toEqual({ value: undefined, done: true });
  }, 1_000);

  it("keeps a callback feed for the next connect()", () => {
    const { client, up } = make();
    up();
    client.subscribeChanges({}, () => {});
    client.close();
    expect(up().of("feedSubscribe").length).toBe(1);
  });
});

describe("a throwing callback does not stop the ones after it", () => {
  const boom = () => {
    throw new Error("ui bug");
  };
  const run = (deliver: () => void) => {
    const quiet = console.error;
    console.error = () => {};
    try {
      deliver();
    } catch {
      // unfixed code throws out of onmessage
    } finally {
      console.error = quiet;
    }
  };

  it("subscribe onError", () => {
    const { client, up } = make();
    const s = up();
    const seen: string[] = [];
    client.subscribe(q(1), () => {}, boom);
    client.subscribe(
      q(1),
      () => {},
      (e) => seen.push(e.code),
    );
    const { queryId } = s.of("subscribe")[0] as Frame;
    run(() => s.deliver(subErr(queryId, "FORBIDDEN")));
    expect(seen).toEqual(["FORBIDDEN"]);
  });

  it("presence onError", () => {
    const { client, up } = make();
    const s = up();
    const seen: string[] = [];
    client.presence("r", undefined, undefined, boom);
    client.presence("r", undefined, undefined, (e) => seen.push(e.code));
    run(() => s.deliver(roomErr("FORBIDDEN")));
    expect(seen).toEqual(["FORBIDDEN"]);
  });

  it("presence onUpdate", () => {
    const { client, up } = make();
    const s = up();
    const seen: number[] = [];
    client.presence("r", undefined, boom);
    client.presence("r", undefined, (m) => seen.push(m.length));
    run(() => s.deliver(snapshot));
    expect(seen).toEqual([1]);
  });
});
