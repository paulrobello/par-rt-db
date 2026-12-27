/** RT-638: releasing a `usePresence` handle twice must not release another's. */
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

function Leaver() {
  const { leavePresence } = usePresence("r");
  return (
    <button type="button" onClick={leavePresence}>
      leave
    </button>
  );
}

function Stayer() {
  return <div>count:{usePresence("r").members.length}</div>;
}

function App() {
  const [mounted, setMounted] = useState(true);
  return (
    <>
      {mounted && <Leaver />}
      <Stayer />
      <button type="button" onClick={() => setMounted(false)}>
        unmount
      </button>
    </>
  );
}

describe("C9: usePresence leave then unmount", () => {
  it("keeps the other component's room", async () => {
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
    await act(async () => {
      s.onopen?.();
      s.deliver({ type: "authOk", user: { kind: "user" } });
    });
    fireEvent.click(screen.getByText("leave"));
    fireEvent.click(screen.getByText("unmount"));
    await act(async () => {
      s.deliver({
        type: "presenceSnapshot",
        room: "r",
        members: [{ connectionId: "a", user: { kind: "user" }, state: null }],
      });
    });
    expect(screen.getByText("count:1")).toBeTruthy();
    expect(s.sent.filter((f) => f.type === "leavePresence")).toEqual([]);
  });
});
