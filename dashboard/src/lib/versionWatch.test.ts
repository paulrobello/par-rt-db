import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// versionWatch is production-gated and carries module state (pendingRemote), so every
// test loads a fresh copy via vi.resetModules + dynamic import.
type Watch = typeof import("./versionWatch");

let watch: Watch;
let location: { pathname: string; search: string; hash: string; replace: ReturnType<typeof vi.fn> };

function stubLocation(url: string): void {
  const u = new URL(url);
  location = {
    pathname: u.pathname,
    search: u.search,
    hash: u.hash,
    replace: vi.fn(),
  };
  Object.defineProperty(window, "location", { value: location, configurable: true });
}

function stubFetchVersion(version: string): void {
  vi.stubGlobal(
    "fetch",
    vi.fn(async () => ({ ok: true, json: async () => ({ version }) })),
  );
}

beforeEach(() => {
  vi.resetModules();
  sessionStorage.clear();
  stubLocation("http://localhost/console");
  watch = undefined as unknown as Watch;
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.unstubAllEnvs();
  vi.useRealTimers();
  document.body.innerHTML = "";
});

async function loadProd(): Promise<void> {
  vi.stubEnv("PROD", true);
  watch = (await import("./versionWatch")) as Watch;
}

describe("versionWatch", () => {
  it("is inert outside production builds", async () => {
    vi.stubEnv("PROD", false);
    watch = (await import("./versionWatch")) as Watch;
    const fetchSpy = vi.fn();
    vi.stubGlobal("fetch", fetchSpy);
    await expect(watch.startupVersionCheck()).resolves.toBe(false);
    watch.startVersionWatch(document.body);
    expect(document.body.children).toHaveLength(0);
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  it("startup mismatch navigates to ?v=<remote> and records the loop guard", async () => {
    await loadProd();
    stubFetchVersion("b2");
    await expect(watch.startupVersionCheck()).resolves.toBe(true);
    expect(location.replace).toHaveBeenCalledWith("/console?v=b2");
    expect(sessionStorage.getItem("par-rt-db:reloaded-for")).toBe("b2");
    expect(fetch).toHaveBeenCalled();
  });

  it("does not navigate twice for the same remote version (loop guard)", async () => {
    await loadProd();
    stubFetchVersion("b2");
    sessionStorage.setItem("par-rt-db:reloaded-for", "b2");
    await expect(watch.startupVersionCheck()).resolves.toBe(false);
    expect(location.replace).not.toHaveBeenCalled();
  });

  it("a guarded startup mismatch queues the chip, shown when the watch starts", async () => {
    await loadProd();
    stubFetchVersion("b2");
    sessionStorage.setItem("par-rt-db:reloaded-for", "b2");
    await watch.startupVersionCheck();
    watch.startVersionWatch(document.body);
    const chip = document.querySelector('[role="status"]');
    expect(chip).not.toBeNull();
    expect((chip as HTMLElement).hidden).toBe(false);
  });

  it("interval poll surfaces the chip on a mid-session deploy; Reload navigates; dismiss hides", async () => {
    await loadProd();
    stubFetchVersion("test");
    vi.useFakeTimers();
    watch.startVersionWatch(document.body);
    const chip = document.querySelector('[role="status"]') as HTMLElement;
    expect(chip.hidden).toBe(true);

    vi.stubGlobal(
      "fetch",
      vi.fn(async () => ({ ok: true, json: async () => ({ version: "c3" }) })),
    );
    await vi.advanceTimersByTimeAsync(5 * 60_000);
    expect(chip.hidden).toBe(false);

    (chip.querySelector("button") as HTMLButtonElement).click();
    expect(location.replace).toHaveBeenCalledWith("/console?v=c3");
    expect(sessionStorage.getItem("par-rt-db:reloaded-for")).toBe("c3");

    (chip.querySelectorAll("button")[1] as HTMLButtonElement).click();
    expect(chip.hidden).toBe(true);
  });

  it("a dismissed version is not re-shown by the next poll", async () => {
    await loadProd();
    stubFetchVersion("c3");
    vi.useFakeTimers();
    watch.startVersionWatch(document.body);
    const chip = document.querySelector('[role="status"]') as HTMLElement;
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => ({ ok: true, json: async () => ({ version: "c3" }) })),
    );
    await vi.advanceTimersByTimeAsync(5 * 60_000);
    expect(chip.hidden).toBe(false);
    (chip.querySelectorAll("button")[1] as HTMLButtonElement).click();
    expect(chip.hidden).toBe(true);
    await vi.advanceTimersByTimeAsync(5 * 60_000);
    expect(chip.hidden).toBe(true);
  });
});
