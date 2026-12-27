/** Round 8 review follow-ups: hooks must not throw from effects, and a release
 * must only undo the join it made. */
import { act, fireEvent, render, screen } from "@testing-library/react";
import { useState } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { RtDbClient, type WebSocketLike } from "../src/client.js";
import { RtDbProvider, usePaginatedQuery, usePresence, useQuery } from "../src/react.js";

class Sock implements WebSocketLike {
  onopen: (() => void) | null = null;
  onmessage: ((ev: { data: unknown }) => void) | null = null;
  onclose: ((ev: { code: number; reason: string }) => void) | null = null;
  onerror: (() => void) | null = null;
  sent: Array<Record<string, any>> = [];
  send(d: string) {
    this.sent.push(JSON.parse(d));
  }
  close() {}
  deliver(m: unknown) {
    this.onmessage?.({ data: JSON.stringify(m) });
  }
  of(type: string) {
    return this.sent.filter((f) => f.type === type);
  }
}

const big = "x".repeat(70_000);
let errors: ReturnType<typeof vi.spyOn>;
beforeEach(() => {
  errors = vi.spyOn(console, "error").mockImplementation(() => {});
});
afterEach(() => errors.mockRestore());

async function mount(ui: React.ReactNode) {
  const sockets: Sock[] = [];
  const client = new RtDbClient({
    url: "ws://h",
    db: "d",
    getToken: () => "tok",
    webSocketFactory: () => {
      const s = new Sock();
      sockets.push(s);
      return s;
    },
    setTimeoutImpl: () => 0 as unknown as ReturnType<typeof setTimeout>,
    clearTimeoutImpl: () => {},
  });
  const view = render(
    <RtDbProvider client={client} authBaseUrl="http://h">
      {ui}
    </RtDbProvider>,
  );
  const s = sockets[0] as Sock;
  await act(async () => {
    s.onopen?.();
    s.deliver({ type: "authOk", user: { kind: "user" } });
  });
  return { client, s, view };
}

const reported = () =>
  errors.mock.calls.some((c: unknown[]) => String(c.join(" ")).includes("frame too large"));

function OversizeQuery() {
  const v = useQuery({ json: { table: "items", index: big, eq: [] } });
  return <div>value:{String(v)}</div>;
}

function OversizePresence() {
  const { members, leavePresence } = usePresence(big);
  return (
    <button type="button" onClick={leavePresence}>
      members:{members.length}
    </button>
  );
}

function OversizePaginated() {
  const { data } = usePaginatedQuery(() => ({ table: "items", index: big, eq: [] }));
  return <div>docs:{data.length}</div>;
}

function Member() {
  return <div>count:{usePresence("r").members.length}</div>;
}

function JoinTwice() {
  const [a, setA] = useState(true);
  const [b, setB] = useState(false);
  return (
    <>
      {a && <Member />}
      {b && <Member />}
      <button type="button" onClick={() => setB(true)}>
        add
      </button>
      <button type="button" onClick={() => setA(false)}>
        remove
      </button>
    </>
  );
}

describe("hooks given an oversize frame", () => {
  it("useQuery stays undefined and reports it", async () => {
    const { s, view } = await mount(<OversizeQuery />);
    expect(screen.getByText("value:undefined")).toBeTruthy();
    expect(reported()).toBe(true);
    view.unmount();
    expect(s.of("subscribe")).toEqual([]);
    expect(s.of("unsubscribe")).toEqual([]);
  });

  it("usePresence stays empty, reports it and cleans up safely", async () => {
    const { s, view } = await mount(<OversizePresence />);
    fireEvent.click(screen.getByText("members:0"));
    expect(reported()).toBe(true);
    view.unmount();
    expect(s.of("presence")).toEqual([]);
    expect(s.of("leavePresence")).toEqual([]);
  });

  it("usePaginatedQuery stays empty and reports it", async () => {
    const { s, view } = await mount(<OversizePaginated />);
    expect(screen.getByText("docs:0")).toBeTruthy();
    expect(reported()).toBe(true);
    view.unmount();
    expect(s.of("unsubscribe")).toEqual([]);
  });
});

describe("a release from before a refused join", () => {
  it("does not drop a later component's room", async () => {
    const { s } = await mount(<JoinTwice />);
    await act(async () => {
      s.deliver({ type: "presenceErr", room: "r", error: { code: "FORBIDDEN", message: "no" } });
    });
    fireEvent.click(screen.getByText("add"));
    fireEvent.click(screen.getByText("remove"));
    await act(async () => {
      s.deliver({
        type: "presenceSnapshot",
        room: "r",
        members: [{ connectionId: "a", user: { kind: "user" }, state: null }],
      });
    });
    expect(s.of("leavePresence")).toEqual([]);
    expect(screen.getByText("count:1")).toBeTruthy();
  });
});
