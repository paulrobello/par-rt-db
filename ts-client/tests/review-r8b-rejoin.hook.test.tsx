/** A second `usePresence` on a marked room leaves the first one attached. */
import { act, fireEvent, render, screen } from "@testing-library/react";
import { useState } from "react";
import { describe, expect, it } from "vitest";
import { RtDbClient, type WebSocketLike } from "../src/client.js";
import { RtDbProvider, usePresence } from "../src/react.js";

class Sock implements WebSocketLike {
  onopen: (() => void) | null = null;
  onmessage: ((ev: { data: unknown }) => void) | null = null;
  onclose: ((ev: { code: number; reason: string }) => void) | null = null;
  onerror: (() => void) | null = null;
  sent: Array<{ type: string }> = [];
  send(d: string) {
    this.sent.push(JSON.parse(d));
  }
  close() {}
  deliver(m: unknown) {
    this.onmessage?.({ data: JSON.stringify(m) });
  }
}

function Room({ name }: { name: string }) {
  const { members } = usePresence("r");
  return (
    <div>
      {name}:{members.length}
    </div>
  );
}

function App() {
  const [a, setA] = useState(true);
  const [b, setB] = useState(false);
  return (
    <>
      {a && <Room name="a" />}
      {b && <Room name="b" />}
      <button type="button" onClick={() => setB(true)}>
        add
      </button>
      <button type="button" onClick={() => setA(false)}>
        drop-a
      </button>
      <button type="button" onClick={() => setB(false)}>
        drop-b
      </button>
    </>
  );
}

describe("two usePresence components and an early presenceErr", () => {
  it("both get the members, and the last unmount leaves", async () => {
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
    render(
      <RtDbProvider client={client} authBaseUrl="http://h">
        <App />
      </RtDbProvider>,
    );
    const s = sockets[0] as Sock;
    const leaves = () => s.sent.filter((f) => f.type === "leavePresence").length;
    await act(async () => {
      s.onopen?.();
      s.deliver({ type: "authOk", user: { kind: "user" } });
    });
    await act(async () => {
      s.deliver({ type: "presenceErr", room: "r", error: { code: "BAD_REQUEST", message: "no" } });
    });
    fireEvent.click(screen.getByText("add"));
    await act(async () => {
      s.deliver({
        type: "presenceSnapshot",
        room: "r",
        members: [{ connectionId: "a", user: { kind: "user" }, state: null }],
      });
    });
    expect(screen.getByText("a:1")).toBeTruthy();
    expect(screen.getByText("b:1")).toBeTruthy();
    fireEvent.click(screen.getByText("drop-a"));
    expect(leaves()).toBe(0);
    fireEvent.click(screen.getByText("drop-b"));
    expect(leaves()).toBe(1);
  });
});
