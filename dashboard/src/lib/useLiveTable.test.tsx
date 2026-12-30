import { act, renderHook } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// useLiveTable has two paths. The OAuth realtime path subscribes over /sync via
// RtDbClient. The non-OAuth path refreshes off the /admin/stream op feed: while
// the stream reports "connected" a matching {db, table} op triggers a refresh,
// and while it reports anything else a 2s poll arms as a reconnect fallback
// (ARC-123). Both the live and polling paths must clean up on unmount: live
// unsubscribes + closes the client; polling clears its interval.

const mocks = vi.hoisted(() => {
  const unsubSpy = vi.fn();
  const closeSpy = vi.fn();
  const connectSpy = vi.fn();
  const adminQuery = vi.fn();
  // mutable box so the session/admin mocks can return per-test values without
  // re-running the (hoisted) mock factory.
  const box: {
    method: "oauth" | "adminkey";
    connection: "idle" | "connecting" | "connected" | "closed";
    ops: {
      db: string;
      table: string;
      kind: string;
      ts: number;
      seq: number;
      feedEpoch: string;
    }[];
  } = { method: "oauth", connection: "closed", ops: [] };
  const rtDbClientInstance = {
    connect: connectSpy,
    subscribe: vi.fn(
      (_q: unknown, _cb: (v: unknown[]) => void, _onError?: (e: unknown) => void) => unsubSpy,
    ),
    close: closeSpy,
  };
  // Stable identity so the hook's polling effect (which depends on `admin`)
  // doesn't tear down + re-fire on every render. The real AdminProvider memos
  // the client; the mock must too, or stream-driven test rerenders would
  // spuriously re-run the mount-time poll.
  const adminClient = { adminQuery };
  return { unsubSpy, closeSpy, connectSpy, adminQuery, rtDbClientInstance, adminClient, box };
});

vi.mock("@parcom/par-rt-db", () => ({
  // vitest 4 forbids arrow functions as mock constructors; a regular function
  // body is constructable and returns the shared instance when invoked with new.
  RtDbClient: vi.fn(function rtDbClientCtor() {
    return mocks.rtDbClientInstance;
  }),
}));
vi.mock("./admin", () => ({
  useAdmin: () => ({
    client: mocks.adminClient,
    ops: mocks.box.ops,
    connection: mocks.box.connection,
  }),
}));
vi.mock("./session", () => ({
  // read the box at call time so per-test overrides win
  useSession: () => ({ token: "tok", method: mocks.box.method }),
}));

import { useLiveTable } from "./useLiveTable";

describe("useLiveTable cleanup on unmount", () => {
  beforeEach(() => {
    mocks.unsubSpy.mockClear();
    mocks.closeSpy.mockClear();
    mocks.connectSpy.mockClear();
    mocks.adminQuery.mockReset();
    mocks.box.method = "oauth";
    mocks.box.connection = "closed";
    mocks.box.ops = [];
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  it("live (oauth) path: unsubscribes and closes the RtDbClient on unmount", () => {
    mocks.box.method = "oauth";
    const { unmount } = renderHook(() => useLiveTable("db1", "items", "asc", 10));

    expect(mocks.connectSpy).toHaveBeenCalledTimes(1);
    expect(mocks.unsubSpy).not.toHaveBeenCalled();

    unmount();

    expect(mocks.unsubSpy).toHaveBeenCalledTimes(1);
    expect(mocks.closeSpy).toHaveBeenCalledTimes(1);
  });

  it("polling path: clears the timer so adminQuery stops after unmount (reconnect fallback)", async () => {
    vi.useFakeTimers();
    mocks.box.method = "adminkey";
    // Stream NOT connected → 2s fallback interval arms (the historical behavior).
    mocks.box.connection = "closed";
    mocks.adminQuery.mockResolvedValue([]);

    const { unmount } = renderHook(() => useLiveTable("db1", "items", "asc", 10));

    // The hook fires poll() synchronously inside the effect; the awaited
    // adminQuery resolves on the microtask queue and triggers setDocs — wrap
    // the flush in act so React doesn't warn about the state update.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
    });
    const callsAfterInitial = mocks.adminQuery.mock.calls.length;
    expect(callsAfterInitial).toBeGreaterThanOrEqual(1);

    unmount();

    // Advance well past the 2s poll interval; cleanup must have stopped it.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
    });
    expect(mocks.adminQuery.mock.calls.length).toBe(callsAfterInitial);
  });
});

describe("useLiveTable stream-driven refresh (ARC-123)", () => {
  beforeEach(() => {
    mocks.adminQuery.mockReset();
    mocks.box.method = "adminkey";
    mocks.box.connection = "connected";
    mocks.box.ops = [];
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  it("does not arm the 2s poll while the stream is connected", async () => {
    vi.useFakeTimers();
    mocks.adminQuery.mockResolvedValue([]);

    const { unmount } = renderHook(() => useLiveTable("db1", "items", "asc", 10));
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
    });
    // Exactly one call — the mount-time poll. The fallback interval must NOT be
    // armed while connected, so advancing well past 2s adds no further calls.
    const mountCalls = mocks.adminQuery.mock.calls.length;
    expect(mountCalls).toBeGreaterThanOrEqual(1);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(10_000);
    });
    expect(mocks.adminQuery.mock.calls.length).toBe(mountCalls);
    unmount();
  });

  it("refreshes when a stream op matches the viewed {db, table}", async () => {
    mocks.adminQuery.mockResolvedValue([]);

    const { rerender } = renderHook(() => useLiveTable("db1", "items", "asc", 10));
    // Let the mount-time poll flush.
    await act(async () => {
      await Promise.resolve();
      await Promise.resolve();
    });
    const mountCalls = mocks.adminQuery.mock.calls.length;
    expect(mountCalls).toBeGreaterThanOrEqual(1);

    // Seed the high-water mark with a non-matching op (the first sighting marks
    // the watermark without refreshing).
    mocks.box.ops = [{ db: "other", table: "x", kind: "insert", ts: 1, seq: 1, feedEpoch: "e1" }];
    await act(async () => {
      rerender();
    });
    expect(mocks.adminQuery.mock.calls.length).toBe(mountCalls);

    // A matching op arrives → one extra refresh.
    mocks.box.ops = [
      { db: "db1", table: "items", kind: "insert", ts: 2, seq: 2, feedEpoch: "e1" },
      { db: "other", table: "x", kind: "insert", ts: 1, seq: 1, feedEpoch: "e1" },
    ];
    await act(async () => {
      rerender();
    });
    expect(mocks.adminQuery.mock.calls.length).toBe(mountCalls + 1);

    // A non-matching op arrives → no extra refresh.
    mocks.box.ops = [
      { db: "other", table: "y", kind: "patch", ts: 3, seq: 3, feedEpoch: "e1" },
      { db: "db1", table: "items", kind: "insert", ts: 2, seq: 2, feedEpoch: "e1" },
      { db: "other", table: "x", kind: "insert", ts: 1, seq: 1, feedEpoch: "e1" },
    ];
    await act(async () => {
      rerender();
    });
    expect(mocks.adminQuery.mock.calls.length).toBe(mountCalls + 1);
  });
});

describe("useLiveTable op dedup by {feedEpoch, seq}", () => {
  beforeEach(() => {
    mocks.adminQuery.mockReset().mockResolvedValue([]);
    mocks.box.method = "adminkey";
    mocks.box.connection = "connected";
    mocks.box.ops = [];
  });

  const op = (table: string, seq: number, feedEpoch = "e1", ts = 5) => ({
    db: "db1",
    table,
    kind: "insert",
    ts,
    seq,
    feedEpoch,
  });

  // Mounts, then returns a step that delivers one `ops` array (newest first)
  // and reports how many re-queries it caused.
  async function mount() {
    const { rerender } = renderHook(() => useLiveTable("db1", "items", "asc", 10));
    await act(async () => {});
    return async (ops: typeof mocks.box.ops) => {
      const before = mocks.adminQuery.mock.calls.length;
      mocks.box.ops = ops;
      await act(async () => {
        rerender();
      });
      return mocks.adminQuery.mock.calls.length - before;
    };
  }

  it("refreshes on the second op of a transaction, which shares its ts", async () => {
    const step = await mount();
    const seed = op("x", 1, "e1", 1);
    await step([seed]);
    const first = op("other", 2);
    expect(await step([first, seed])).toBe(0);
    expect(await step([op("items", 3), first, seed])).toBe(1);
  });

  it("causes no refresh for frames replayed after a reconnect", async () => {
    const step = await mount();
    await step([op("x", 1)]);
    expect(await step([op("items", 2), op("x", 1)])).toBe(1);
    expect(await step([op("x", 1), op("items", 2), op("x", 1)])).toBe(0);
    expect(await step([op("items", 2), op("x", 1), op("items", 2)])).toBe(0);
    // The mark stayed at the highest seq, and a newer op still counts.
    expect(await step([op("items", 3), op("items", 2), op("x", 1)])).toBe(1);
  });

  it("refreshes after an epoch change although seq restarted", async () => {
    const step = await mount();
    await step([op("x", 9)]);
    const restarted = op("items", 1, "e2");
    expect(await step([restarted, op("items", 9)])).toBe(1);
    expect(await step([op("x", 2, "e2"), restarted, op("items", 9)])).toBe(0);
  });
});

describe("useLiveTable refused subscription (OAuth)", () => {
  beforeEach(() => {
    mocks.box.method = "oauth";
    mocks.rtDbClientInstance.subscribe.mockClear();
  });

  it("shows the refusal and stops loading, and a later value clears it", () => {
    const { result } = renderHook(() => useLiveTable("db1", "items", "asc", 10));
    const [, onValue, onError] = mocks.rtDbClientInstance.subscribe.mock.calls[0];
    act(() => {
      onError?.(Object.assign(new Error("result too large"), { code: "PAYLOAD_TOO_LARGE" }));
    });
    expect(result.current.error).toContain("result too large");
    expect(result.current.loading).toBe(false);
    act(() => {
      onValue([]);
    });
    expect(result.current.error).toBeNull();
  });
});

describe("useLiveTable overlapping polls", () => {
  beforeEach(() => {
    mocks.adminQuery.mockReset();
    mocks.box.method = "adminkey";
    mocks.box.connection = "connected";
    mocks.box.ops = [];
  });

  const doc = (_id: string) => ({ _id, _creationTime: 1, _version: 1 });

  // Every query is held until the test answers it.
  async function mount() {
    const calls: { ok: (v: unknown) => void; fail: (e: unknown) => void }[] = [];
    mocks.adminQuery.mockImplementation(
      () => new Promise((ok, fail) => calls.push({ ok, fail })),
    );
    const view = renderHook(() => useLiveTable("db1", "items", "asc", 10));
    await act(async () => {
      void view.result.current.refresh();
      void view.result.current.refresh();
    });
    return { ...view, calls, ids: () => view.result.current.docs.map((d) => d._id) };
  }

  it("drops a late older answer and shows an older one that arrives first", async () => {
    const { calls, ids, result } = await mount();
    await act(async () => calls[1].ok([doc("b")]));
    expect(ids()).toEqual(["b"]);
    expect(result.current.loading).toBe(false);
    await act(async () => calls[0].ok([doc("a")]));
    expect(ids()).toEqual(["b"]);
    await act(async () => calls[2].ok([doc("c")]));
    expect(ids()).toEqual(["c"]);
  });

  it("drops a late older error", async () => {
    const { calls, ids, result } = await mount();
    await act(async () => calls[2].ok([doc("c")]));
    await act(async () => calls[1].fail(new Error("old failure")));
    expect(result.current.error).toBeNull();
    expect(ids()).toEqual(["c"]);
  });
});

describe("useLiveTable first op after an empty feed", () => {
  beforeEach(() => {
    mocks.adminQuery.mockReset().mockResolvedValue([]);
    mocks.box.method = "adminkey";
    mocks.box.connection = "connected";
    mocks.box.ops = [];
  });

  it("refreshes exactly once for the first matching op", async () => {
    const { rerender } = renderHook(() => useLiveTable("db1", "items", "asc", 10));
    await act(async () => {});
    const mountCalls = mocks.adminQuery.mock.calls.length;
    mocks.box.ops = [
      { db: "db1", table: "items", kind: "insert", ts: 1, seq: 1, feedEpoch: "e1" },
    ];
    await act(async () => rerender());
    await act(async () => rerender());
    expect(mocks.adminQuery.mock.calls.length).toBe(mountCalls + 1);
  });
});
