// Pure new-version logic: what to do with a fetched `version.json`, the cache-busting
// reload URL, and the check throttle. The DOM and network wiring lives in versionWatch.ts.

export type VersionAction = "none" | "reload" | "chip";
export type VersionPhase = "startup" | "interval";

/** Query parameter that busts a cached index.html on an update reload. */
export const VERSION_PARAM = "v";
/** sessionStorage: the remote version we already reloaded for (reload loop guard). */
export const RELOADED_FOR_KEY = "par-rt-db:reloaded-for";
export const CHECK_INTERVAL_MS = 5 * 60_000;
export const MIN_CHECK_GAP_MS = 60_000;
export const FETCH_TIMEOUT_MS = 5_000;

/**
 * Same version or no answer: nothing. A startup mismatch reloads once per remote version; if that
 * reload still came back stale or the mismatch shows up mid-session, offer the chip.
 */
export function decideVersionAction(o: {
  current: string;
  remote: string | null;
  phase: VersionPhase;
  reloadedFor: string | null;
}): VersionAction {
  if (o.remote === null || o.remote === o.current) return "none";
  if (o.phase === "startup" && o.reloadedFor !== o.remote) return "reload";
  return "chip";
}

/** `{ "version": "..." }` → the version string, or null for anything else. */
export function parseVersionJson(data: unknown): string | null {
  if (typeof data !== "object" || data === null) return null;
  const v = (data as { version?: unknown }).version;
  return typeof v === "string" && v.length > 0 && v.length <= 200 ? v : null;
}

/** Same page with `?v=<version>` set (other parameters and the hash kept). */
export function bustUrl(pathname: string, search: string, hash: string, version: string): string {
  const q = new URLSearchParams(search);
  q.set(VERSION_PARAM, version);
  return `${pathname}?${q.toString()}${hash}`;
}

/** The search string without `v`, or null when there is no `v` to strip. */
export function stripVersionParam(search: string): string | null {
  const q = new URLSearchParams(search);
  if (!q.has(VERSION_PARAM)) return null;
  q.delete(VERSION_PARAM);
  const rest = q.toString();
  return rest ? `?${rest}` : "";
}

/** Throttle for visibility-triggered checks. */
export function shouldCheckNow(now: number, lastCheck: number | null, minGapMs: number): boolean {
  return lastCheck === null || now - lastCheck >= minGapMs;
}

/** `?versioncheckms=N` (test hook): check every N ms (min 100) with the same gap for throttling. */
export function parseCheckInterval(search: string): number | null {
  const raw = new URLSearchParams(search).get("versioncheckms");
  if (raw === null || !/^\d+$/.test(raw)) return null;
  return Math.max(100, Number(raw));
}
