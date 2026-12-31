import { RtDbError } from "./errors.js";
import type { ClientMessage } from "./protocol.js";

export const DEFAULT_BACKOFF = { baseMs: 500, maxMs: 15_000 };
export const DEFAULT_HEARTBEAT_MS = 20_000;
export const DEFAULT_AUTH_UNREACHABLE_AFTER = 5;
/** Frames sent per window while replaying a session. The server closes a
 * connection that sends more than 200 frames in any rolling 10 s. */
export const REPLAY_BURST = 150;
/** The server's 10 s, plus slack for frames that bunch up in transit. */
export const REPLAY_WINDOW_MS = 11_000;
/** How long one attempt, `getToken` included, may take to reach `authOk`. */
export const AUTH_TIMEOUT_MS = 15_000;
/** How long a session must last for the reconnect backoff to restart. */
export const STABLE_SESSION_MS = 5_000;
/**
 * App-range close code we use for the drops WE initiate (heartbeat timeout,
 * socket error). The WebSocket spec forbids passing the reserved 1006 to
 * `close()` (it throws `InvalidAccessError`), so we must use 1000 or a
 * 4000–4999 code. `handleClose` treats any non-4401 code as a reconnectable drop.
 */
export const CLOSE_APP_DROP = 4000;

/** The server closes a connection that sends a larger text frame. */
const MAX_FRAME_BYTES = 64 * 1024;

/** Counted by hand: older React Native engines have no `TextEncoder`. */
function utf8Length(text: string): number {
  let length = 0;
  for (const char of text) {
    const code = char.codePointAt(0) as number;
    length += code < 0x80 ? 1 : code < 0x800 ? 2 : code < 0x10000 ? 3 : 4;
  }
  return length;
}

/** The `BAD_REQUEST` for a frame the server would not accept, or `null`. */
export function frameSizeError(frame: ClientMessage): RtDbError | null {
  const length = utf8Length(JSON.stringify(frame));
  return length > MAX_FRAME_BYTES
    ? new RtDbError(
        "BAD_REQUEST",
        `frame too large: ${length} bytes exceeds the limit of ${MAX_FRAME_BYTES}`,
      )
    : null;
}

/** Runs an application callback, so that its throw cannot abort the client's own
 * bookkeeping (a reconnect, above all). */
export function isolate(callback: () => void): void {
  try {
    callback();
  } catch (error) {
    console.error("RtDbClient listener threw", error);
  }
}

export function isThenable(value: unknown): value is Promise<unknown> {
  return (
    typeof value === "object" &&
    value !== null &&
    typeof (value as { then?: unknown }).then === "function"
  );
}

export function httpToWs(url: string): string {
  return url.replace(/^http/, "ws").replace(/\/+$/, "");
}

/** The HTTP form of a `ws://`/`wss://` URL; any other URL is returned as is. */
export function wsToHttp(url: string): string {
  return url.replace(/^ws(s?):\/\//, "http$1://");
}
