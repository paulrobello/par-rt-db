/** `usePresence` keeps its room when an update is refused before the first snapshot. */
import { act, render, screen } from "@testing-library/react";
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

function Room() {
  const { members, updatePresence } = usePresence("r");
  return (
    <button type="button" onClick={() => updatePresence(1, 1e12)}>
      count:{members.length}
    </button>
  );
}

describe("usePresence and an early presenceErr", () => {
  it("delivers the members and leaves on unmount", async () => {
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
        <Room />
      </RtDbProvider>,
    );
    const s = sockets[0] as Sock;
    await act(async () => {
      s.onopen?.();
      s.deliver({ type: "authOk", user: { kind: "user" } });
    });
    await act(async () => {
      screen.getByText("count:0").click();
      s.deliver({ type: "presenceErr", room: "r", error: { code: "BAD_REQUEST", message: "no" } });
      s.deliver({
        type: "presenceSnapshot",
        room: "r",
        members: [{ connectionId: "a", user: { kind: "user" }, state: null }],
      });
    });
    expect(screen.getByText("count:1")).toBeTruthy();
    view.unmount();
    expect(s.sent.filter((f) => f.type === "leavePresence").length).toBe(1);
  });
});
