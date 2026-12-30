import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";

const c = vi.hoisted(() => ({ getConfig: vi.fn(), patchConfig: vi.fn() }));
vi.mock("../../lib/admin", () => ({ useAdmin: () => ({ client: c }) }));

import { ConfigPage } from "../ConfigPage";

const cfg = {
  port: 1,
  publicUrl: "",
  githubBaseUrl: "",
  githubApiUrl: "",
  databaseUrlConfigured: true,
  adminKeyConfigured: true,
  githubConfigured: false,
  googleConfigured: false,
  gitlabConfigured: false,
  oidcConfigured: false,
  storageSignedUrls: { mode: "off", databases: [] },
  version: "0",
  gitCommit: "a",
  admins: [],
  hot: {
    allowedOrigins: [],
    sessionTtlDays: 7,
    maxFileSize: 1000001,
    idempotencyTtlMs: 300000,
    maxTablesPerDb: 41,
    maxStorageBytesPerDb: 5000001,
    maxSubsPerDb: 43,
    changeLogMaxRows: 100000,
    perTokenRpm: 600,
    perDbRpm: 6000,
  },
};

// [shown value, the field's error message]
const FIELDS = [
  ["7", /session TTL must be/],
  ["1000001", /max file size must be/],
  ["300000", /idempotency TTL must be/],
  ["41", /max tables per db must be/],
  ["5000001", /max storage per db must be/],
  ["43", /max subs per db must be/],
  ["100000", /change-log retention must be/],
] as const;

async function open(shown: string) {
  const user = userEvent.setup();
  render(<ConfigPage />);
  const input = await screen.findByDisplayValue(shown, {}, { timeout: 60_000 });
  const save = screen.getByRole("button", { name: "save" });
  return { user, input, save };
}

// The long ceilings only catch a hang: userEvent is slow on a loaded machine.
describe("ConfigPage numeric hot knobs", { timeout: 60_000 }, () => {
  beforeEach(() => {
    c.getConfig.mockReset().mockResolvedValue(cfg);
    c.patchConfig.mockReset().mockImplementation(async (p: object) => ({
      ...cfg,
      hot: { ...cfg.hot, ...p },
    }));
  });

  it.each(FIELDS)("refuses a blank value in the field showing %s", async (shown, message) => {
    const { user, input, save } = await open(shown);
    await user.clear(input);
    await user.click(save);
    expect(await screen.findByText(message, {}, { timeout: 60_000 })).toBeTruthy();
    await user.type(input, "  ");
    await user.click(save);
    expect(await screen.findByText(message, {}, { timeout: 60_000 })).toBeTruthy();
    expect(c.patchConfig).not.toHaveBeenCalled();
  });

  it.each(["1.5", "-1", "+1", "1e3", "0x10", "99999999999999999999"])("refuses %s", async (bad) => {
    const { user, input, save } = await open("41");
    await user.clear(input);
    await user.type(input, bad);
    await user.click(save);
    expect(
      await screen.findByText(/max tables per db must be/, {}, { timeout: 60_000 }),
    ).toBeTruthy();
    expect(c.patchConfig).not.toHaveBeenCalled();
  });

  it("saves an explicit 0 for a quota, trimming the text", async () => {
    const { user, input, save } = await open("5000001");
    await user.clear(input);
    await user.type(input, " 0 ");
    await user.click(save);
    expect(await screen.findByText("applied live", {}, { timeout: 60_000 })).toBeTruthy();
    expect(c.patchConfig).toHaveBeenCalledWith(
      expect.objectContaining({ maxStorageBytesPerDb: 0 }),
    );
  });

  it("still refuses an idempotency TTL of 0", async () => {
    const { user, input, save } = await open("300000");
    await user.clear(input);
    await user.type(input, "0");
    await user.click(save);
    expect(
      await screen.findByText(/idempotency TTL must be/, {}, { timeout: 60_000 }),
    ).toBeTruthy();
    expect(c.patchConfig).not.toHaveBeenCalled();
  });
});
