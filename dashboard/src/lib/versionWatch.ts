// New-version checks against `/version.json` (written at build by the vite.config.ts plugin):
// once at startup (navigate straight to the new build) and every few minutes while the console
// is open (a dismissible "New version available · Reload" chip). Production builds only;
// network and parse errors are ignored.
import {
  bustUrl,
  CHECK_INTERVAL_MS,
  decideVersionAction,
  FETCH_TIMEOUT_MS,
  MIN_CHECK_GAP_MS,
  parseCheckInterval,
  parseVersionJson,
  RELOADED_FOR_KEY,
  shouldCheckNow,
  stripVersionParam,
} from "./versionCheck";

export const APP_VERSION: string = __APP_VERSION__;

let pendingRemote: string | null = null;

function enabled(): boolean {
  return import.meta.env.PROD;
}

function sessionGet(key: string): string | null {
  try {
    return globalThis.sessionStorage?.getItem(key) ?? null;
  } catch {
    return null;
  }
}

function sessionSet(key: string, value: string): void {
  try {
    globalThis.sessionStorage?.setItem(key, value);
  } catch {
    // blocked storage: worst case one extra reload, then the chip
  }
}

async function fetchRemoteVersion(): Promise<string | null> {
  const ctrl = new AbortController();
  const timer = window.setTimeout(() => ctrl.abort(), FETCH_TIMEOUT_MS);
  try {
    const res = await fetch(`/version.json?t=${Date.now()}`, {
      cache: "no-store",
      signal: ctrl.signal,
    });
    if (!res.ok) return null;
    return parseVersionJson(await res.json());
  } catch {
    return null;
  } finally {
    window.clearTimeout(timer);
  }
}

/** Navigates to the same page with `?v=<remote>` so any cached index.html is bypassed. */
function reloadTo(remote: string): void {
  sessionSet(RELOADED_FOR_KEY, remote);
  location.replace(bustUrl(location.pathname, location.search, location.hash, remote));
}

/** Drops the `?v=` left by an update reload so it never ends up in bookmarks or shares. */
export function stripVersionFromUrl(): void {
  const search = stripVersionParam(location.search);
  if (search === null) return;
  try {
    history.replaceState(history.state, "", `${location.pathname}${search}${location.hash}`);
  } catch {
    // replaceState can throw in sandboxed frames; the extra parameter is harmless
  }
}

/** Startup check. Resolves true when the page is navigating away to the new build. */
export async function startupVersionCheck(): Promise<boolean> {
  if (!enabled()) return false;
  const remote = await fetchRemoteVersion();
  const action = decideVersionAction({
    current: APP_VERSION,
    remote,
    phase: "startup",
    reloadedFor: sessionGet(RELOADED_FOR_KEY),
  });
  if (action === "reload" && remote !== null) {
    reloadTo(remote);
    return true;
  }
  if (action === "chip") pendingRemote = pendingRemote ?? remote;
  return false;
}

/** Builds the chip: [New version available] [Reload] [×]. Hidden until a mismatch lands. */
function buildChip(): {
  chip: HTMLDivElement;
  onReload: (fn: () => void) => void;
  onDismiss: (fn: () => void) => void;
} {
  const chip = document.createElement("div");
  chip.setAttribute("role", "status");
  chip.hidden = true;
  Object.assign(chip.style, {
    position: "fixed",
    bottom: "16px",
    right: "16px",
    zIndex: "9999",
    display: "flex",
    alignItems: "center",
    gap: "10px",
    padding: "10px 12px",
    background: "var(--surface)",
    border: "1px solid var(--rule-strong)",
    borderRadius: "10px",
    boxShadow: "var(--shadow-card)",
    color: "var(--ink)",
    font: "13px/1 var(--sans)",
  } satisfies Partial<CSSStyleDeclaration>);

  const text = document.createElement("span");
  text.textContent = "New version available";

  const reload = document.createElement("button");
  reload.type = "button";
  reload.textContent = "Reload";
  Object.assign(reload.style, {
    padding: "6px 12px",
    background: "var(--accent)",
    color: "#071018",
    border: "none",
    borderRadius: "8px",
    font: "600 13px/1 var(--sans)",
    cursor: "pointer",
  } satisfies Partial<CSSStyleDeclaration>);

  const close = document.createElement("button");
  close.type = "button";
  close.setAttribute("aria-label", "Dismiss update notice");
  close.textContent = "×";
  Object.assign(close.style, {
    background: "none",
    border: "none",
    color: "var(--ink-2)",
    fontSize: "16px",
    lineHeight: "1",
    cursor: "pointer",
    padding: "2px 4px",
  } satisfies Partial<CSSStyleDeclaration>);

  chip.append(text, reload, close);

  return {
    chip,
    onReload: (fn) => reload.addEventListener("click", () => fn()),
    onDismiss: (fn) => close.addEventListener("click", () => fn()),
  };
}

/** Periodic and tab-refocus checks; a mismatch shows the reload chip. */
export function startVersionWatch(root: HTMLElement): void {
  if (!enabled()) return;
  const override = parseCheckInterval(location.search);
  const every = override ?? CHECK_INTERVAL_MS;
  const gap = override ?? MIN_CHECK_GAP_MS;

  let shownFor: string | null = null;
  let dismissedFor: string | null = null;
  const { chip, onReload, onDismiss } = buildChip();
  const show = (remote: string): void => {
    if (remote === dismissedFor) return;
    shownFor = remote;
    chip.hidden = false;
  };
  onReload(() => {
    if (shownFor === null) return;
    reloadTo(shownFor);
  });
  onDismiss(() => {
    dismissedFor = shownFor;
    chip.hidden = true;
  });
  root.append(chip);

  if (pendingRemote !== null) show(pendingRemote);

  let last: number | null = Date.now();
  let busy = false;
  const check = async (): Promise<void> => {
    if (busy) return;
    busy = true;
    last = Date.now();
    const remote = await fetchRemoteVersion();
    busy = false;
    const action = decideVersionAction({
      current: APP_VERSION,
      remote,
      phase: "interval",
      reloadedFor: null,
    });
    if (action === "chip" && remote !== null) show(remote);
  };
  window.setInterval(() => void check(), every);
  document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "visible" && shouldCheckNow(Date.now(), last, gap)) {
      void check();
    }
  });
}
