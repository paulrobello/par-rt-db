import { expect, it, vi } from "vitest";
import { RtDbAdminClient, RtDbHttpClient } from "../src/index.js";

it("uses machine credentials only on the private schema and grant routes", async () => {
  const fetch = vi.fn().mockImplementation(async () => Response.json({ ok: true }));
  const client = new RtDbHttpClient({
    url: "https://example.test",
    db: "demo",
    token: "machine",
    fetch,
  });
  await client.fetchSchema();
  await client.mintShareGrant({ table: "docs", id: "a", blobId: "b", ttlSeconds: 60 });
  await client.revokeShareGrant("grant");
  await client.readShare("grant");
  await client.getShareSignedUrl("grant", 30);
  expect(
    fetch.mock.calls.map(([url, init]) => [url, init.method, init.headers.Authorization]),
  ).toEqual([
    ["https://example.test/api/db/demo/schema", "GET", "Bearer machine"],
    ["https://example.test/api/db/demo/share-grants", "POST", "Bearer machine"],
    ["https://example.test/api/db/demo/share-grants/grant", "DELETE", "Bearer machine"],
    ["https://example.test/share/grant", "GET", undefined],
    ["https://example.test/share/grant/signed-url?ttlSeconds=30", "GET", undefined],
  ]);
  expect(JSON.parse(fetch.mock.calls[1][1].body)).toEqual({
    table: "docs",
    id: "a",
    blobId: "b",
    ttlSeconds: 60,
  });
  await expect(client.readShare("..")).rejects.toThrow();
  expect(fetch).toHaveBeenCalledTimes(5);
});

it("uses the returned quiescence generation to reopen writes", async () => {
  const fetch = vi
    .fn()
    .mockImplementation(async () => Response.json({ quiesced: true, generation: 17 }));
  const admin = new RtDbAdminClient({ url: "https://example.test", adminKey: "admin", fetch });
  await admin.getQuiesce("demo");
  const state = await admin.quiesce("demo");
  await admin.unquiesce("demo", state.generation);
  expect(
    fetch.mock.calls.map(([url, init]) => [
      url,
      init.method,
      init.headers["x-rtdb-quiesce-generation"],
    ]),
  ).toEqual([
    ["https://example.test/admin/db/demo/quiesce", "GET", undefined],
    ["https://example.test/admin/db/demo/quiesce", "POST", undefined],
    ["https://example.test/admin/db/demo/quiesce", "DELETE", "17"],
  ]);
});
