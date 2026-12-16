import { describe, expect, it } from "vitest";
import {
  bustUrl,
  CHECK_INTERVAL_MS,
  decideVersionAction,
  parseCheckInterval,
  parseVersionJson,
  stripVersionParam,
  shouldCheckNow,
  VERSION_PARAM,
} from "./versionCheck";

describe("versionCheck (pure)", () => {
  it("CHECK_INTERVAL_MS is 5 minutes", () => {
    expect(CHECK_INTERVAL_MS).toBe(300_000);
  });

  it("startup mismatch without a prior reload says reload", () => {
    expect(
      decideVersionAction({ current: "a", remote: "b", phase: "startup", reloadedFor: null }),
    ).toBe("reload");
  });

  it("a startup reload for the same remote version is not repeated (loop guard)", () => {
    expect(
      decideVersionAction({ current: "a", remote: "b", phase: "startup", reloadedFor: "b" }),
    ).toBe("chip");
  });

  it("a startup mismatch for a NEW remote version reloads again", () => {
    expect(
      decideVersionAction({ current: "a", remote: "c", phase: "startup", reloadedFor: "b" }),
    ).toBe("reload");
  });

  it("a mid-session (interval) mismatch says chip, never an auto reload", () => {
    expect(
      decideVersionAction({ current: "a", remote: "b", phase: "interval", reloadedFor: null }),
    ).toBe("chip");
  });

  it("same version and missing version.json mean no action", () => {
    expect(
      decideVersionAction({ current: "a", remote: "a", phase: "startup", reloadedFor: null }),
    ).toBe("none");
    expect(
      decideVersionAction({ current: "a", remote: null, phase: "interval", reloadedFor: null }),
    ).toBe("none");
  });

  it("parses {version} and rejects junk", () => {
    expect(parseVersionJson({ version: "abc-123" })).toBe("abc-123");
    expect(parseVersionJson({ version: "" })).toBe(null);
    expect(parseVersionJson({ version: 42 })).toBe(null);
    expect(parseVersionJson({})).toBe(null);
    expect(parseVersionJson(null)).toBe(null);
    expect(parseVersionJson("x")).toBe(null);
  });

  it("bustUrl keeps other params and the hash", () => {
    expect(bustUrl("/dbs", "?db=x", "#h", "b")).toBe("/dbs?db=x&v=b#h");
    expect(bustUrl("/dbs", "", "", "b")).toBe("/dbs?v=b");
    expect(bustUrl("/dbs", "?v=old", "#h", "b")).toBe("/dbs?v=b#h");
  });

  it("stripVersionParam removes only v", () => {
    expect(stripVersionParam("?v=b")).toBe("");
    expect(stripVersionParam("?db=x&v=b")).toBe("?db=x");
    expect(stripVersionParam("?db=x")).toBe(null);
  });

  it("shouldCheckNow throttles re-focus checks", () => {
    expect(shouldCheckNow(1000, null, 500)).toBe(true);
    expect(shouldCheckNow(1000, 600, 500)).toBe(false);
    expect(shouldCheckNow(1000, 500, 500)).toBe(true);
  });

  it("parseCheckInterval accepts digits with a 100ms floor, rejects junk", () => {
    expect(parseCheckInterval("?versioncheckms=250")).toBe(250);
    expect(parseCheckInterval("?versioncheckms=1")).toBe(100);
    expect(parseCheckInterval("?versioncheckms=x")).toBe(null);
    expect(parseCheckInterval("")).toBe(null);
  });

  it("VERSION_PARAM is v", () => {
    expect(VERSION_PARAM).toBe("v");
  });
});
