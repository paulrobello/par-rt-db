/** A join released through its own handle never releases another join. */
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

const refused = {
  type: "presenceErr",
  room: "r",
  error: { code: "FORBIDDEN", message: "no" },
};
const members = [{ connectionId: "a", user: { kind: "user" }, state: null }];
const snapshot = { type: "presenceSnapshot", room: "r", members };

describe("presence().leave() after a refused join", () => {
  it.each(["another caller", "the same caller"])("keeps the later join of %s", (who) => {
    const { client, up } = make();
    const s = up();
    const seen: unknown[] = [];
    const later = (m: unknown) => seen.push(m);
    const first = who === "the same caller" ? later : () => {};
    const stale = client.presence("r", undefined, first);
    s.deliver(refused);
    client.presence("r", undefined, later);
    stale.leave();
    stale();
    s.deliver(snapshot);
    expect(s.of("leavePresence")).toEqual([]);
    expect(seen).toEqual([members]);
  });

  it("releases its own join once, and the last one leaves the room", () => {
    const { client, up } = make();
    const s = up();
    const a = client.presence("r");
    const b = client.presence("r");
    a.leave();
    a.leave();
    expect(s.of("leavePresence")).toEqual([]);
    b.leave();
    expect(s.of("leavePresence").length).toBe(1);
  });
});
