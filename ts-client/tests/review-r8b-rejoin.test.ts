/** A fresh join of a marked room keeps the earlier handles attached. */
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

const refused = { type: "presenceErr", room: "r", error: { code: "BAD_REQUEST", message: "no" } };
const members = [{ connectionId: "a", user: { kind: "user" }, state: null }];
const snapshot = { type: "presenceSnapshot", room: "r", members };

function two(secondState?: unknown) {
  const h = make();
  const s = h.up();
  const seenA: unknown[] = [];
  const seenB: unknown[] = [];
  const errorsA: string[] = [];
  const a = h.client.presence(
    "r",
    "mine",
    (m) => seenA.push(m),
    (e) => errorsA.push(e.code),
  );
  s.deliver(refused);
  const b = h.client.presence("r", secondState, (m) => seenB.push(m));
  return { ...h, s, a, b, seenA, seenB, errorsA };
}

describe("a second join of a marked room", () => {
  it("sends a new join and both handles get its snapshot", () => {
    const { s, seenA, seenB } = two();
    expect(s.of("presence").map((f) => f.state)).toEqual(["mine", "mine"]);
    s.deliver(snapshot);
    expect(seenA).toEqual([members]);
    expect(seenB).toEqual([members]);
  });

  it("publishes the second join's own state, as two ordinary joins do", () => {
    const { s } = two("theirs");
    expect(s.of("presence").map((f) => f.state)).toEqual(["mine", "theirs"]);
  });

  it("replays the room again after the new join", () => {
    const { s, sockets, advance } = two();
    s.drop();
    advance(1_000);
    const next = sockets.at(-1) as Sock;
    next.auth();
    expect(next.of("presence").length).toBe(1);
  });

  it.each(["a", "b"] as const)("is left only after both, %s first", (first) => {
    const h = two();
    const [x, y] = first === "a" ? [h.a, h.b] : [h.b, h.a];
    x.leave();
    x.leave();
    x();
    expect(h.s.of("leavePresence")).toEqual([]);
    h.s.deliver(snapshot);
    expect(first === "a" ? h.seenB : h.seenA).toEqual([members]);
    expect(first === "a" ? h.seenA : h.seenB).toEqual([]);
    y.leave();
    expect(h.s.of("leavePresence").length).toBe(1);
  });

  it("does not bring back a handle that stopped listening", () => {
    const { client, up } = make();
    const s = up();
    const seen: unknown[] = [];
    const errors: unknown[] = [];
    const a = client.presence(
      "r",
      undefined,
      (m) => seen.push(m),
      (e) => errors.push(e),
    );
    s.deliver(refused);
    a();
    client.presence("r");
    s.deliver(snapshot);
    s.deliver(refused);
    expect(seen).toEqual([]);
    expect(errors.length).toBe(1);
  });

  it("keeps a callback two handles share until both stop listening", () => {
    const { client, up } = make();
    const s = up();
    const seen: unknown[] = [];
    const cb = (m: unknown) => seen.push(m);
    const a = client.presence("r", undefined, cb);
    const b = client.presence("r", undefined, cb);
    a();
    a();
    s.deliver(snapshot);
    expect(seen).toEqual([members]);
    b();
    s.deliver(snapshot);
    expect(seen).toEqual([members]);
  });
});
