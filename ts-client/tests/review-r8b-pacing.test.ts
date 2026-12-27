/** Live frames share the server's rate window with the post-auth replay. */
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

const subscribeMany = (client: RtDbClient, n: number) =>
  Array.from({ length: n }, (_, i) => client.subscribe(q(i), () => {}));

/** Fills the window: the auth frame plus 149 subscriptions. */
function full(opts: Record<string, unknown> = {}) {
  const h = make(opts);
  const s = h.up();
  subscribeMany(h.client, 149);
  return { ...h, s };
}

describe("live frames are paced", () => {
  it("delays nothing and adds no timer below the limit", () => {
    const { client, up, timers, delays } = make();
    const s = up();
    const before = [delays.length, timers.size];
    subscribeMany(client, 149);
    expect(s.sent.length).toBe(150);
    expect([delays.length, timers.size]).toEqual(before);
  });

  it("keeps a burst of mixed calls on one session, in call order", () => {
    const { client, up, advance } = make();
    const s = up();
    for (let i = 0; i < 120; i++) {
      client.subscribe(q(i), () => {});
      void client.mutate(insert(i)).catch(() => {});
      void client.listSchedules().catch(() => {});
      void client.listWorkflows().catch(() => {});
    }
    expect(s.sent.length).toBe(150);
    advance(60_000);
    expect(s.dead).toBe(false);
    const kinds = s.sent.slice(1).map((f) => f.type);
    expect(kinds).toEqual(
      Array.from({ length: 120 }, () => [
        "subscribe",
        "mutate",
        "listSchedules",
        "listWorkflows",
      ]).flat(),
    );
  });

  it("never delays a heartbeat ping", () => {
    const { client, up, advance } = make({ heartbeatMs: 4_000 });
    const s = up();
    subscribeMany(client, 400);
    s.deliver({ type: "pong" });
    advance(4_000);
    expect(s.of("ping").length).toBe(1);
    expect(s.of("subscribe").length).toBe(149);
  });

  it("resends a waiting call after a drop and rejects only a sent one", async () => {
    const { client, up, advance, sockets } = make();
    const s = up();
    const sent = client.mutate(insert("sent"));
    subscribeMany(client, 148);
    const waiting = client.mutate(insert("waiting"));
    void waiting.catch(() => {});
    expect(s.of("mutate").length).toBe(1);
    s.drop();
    await expect(sent).rejects.toThrow("connection closed");
    advance(1_000);
    const next = sockets.at(-1) as Sock;
    next.auth();
    advance(30_000);
    expect(next.of("mutate").map((f) => f.txn.steps[0].doc.v)).toEqual(["waiting"]);
    next.deliver({ type: "mutateOk", mutId: next.of("mutate")[0]?.mutId, results: [] });
    await expect(waiting).resolves.toEqual([]);
  });

  it("rejects waiting calls on close() and leaves no timer", async () => {
    const { client, timers } = full();
    const calls = [client.mutate(insert(1)), client.listSchedules(), client.listWorkflows()].map(
      (p: Promise<unknown>) => expect(p).rejects.toThrow("client is closed"),
    );
    client.close();
    await Promise.all(calls);
    expect(timers.size).toBe(0);
  });

  it("does not lose unsubscribe, leave or feed close", () => {
    const { client, s, advance } = full();
    const off = client.subscribe(q("late"), () => {});
    client.presence("r");
    const stop = client.subscribeChanges({}, () => {});
    off();
    client.leavePresence("r");
    stop();
    expect(s.sent.length).toBe(150);
    advance(11_000);
    expect(s.sent.slice(150).map((f) => f.type)).toEqual([
      "subscribe",
      "presence",
      "feedSubscribe",
      "unsubscribe",
      "leavePresence",
      "feedUnsubscribe",
    ]);
  });

  it("replaces a waiting presence update, but not across a leave", () => {
    const { client, s, advance } = full();
    client.presence("r", 0);
    client.updatePresence("r", 1);
    client.updatePresence("r", 2);
    client.leavePresence("r");
    client.presence("r", 3);
    client.updatePresence("r", 4);
    client.updatePresence("r", 5);
    advance(11_000);
    expect(s.sent.slice(150).map((f) => [f.type, f.state])).toEqual([
      ["presence", 0],
      ["presenceState", 2],
      ["leavePresence", undefined],
      ["presence", 3],
      ["presenceState", 5],
    ]);
  });
});
