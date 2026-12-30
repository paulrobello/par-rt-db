import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { describe, expect, it } from "vitest";
import { RtDbAdminClient } from "../src/admin";
import type { MetricsSnapshot, SlowQueryEntry } from "../src/admin/types";

// The server builds these shapes from its real structs
// (protocol::tests::admin_http_shapes_fixture_parity).
const shapes = JSON.parse(
  readFileSync(resolve(__dirname, "../../wire-corpus/http-shapes.json"), "utf8"),
) as { metricsSnapshot: MetricsSnapshot; slowQueryEntry: SlowQueryEntry };

const client = (body: unknown) =>
  new RtDbAdminClient({
    url: "http://rtdb.test",
    adminKey: "k",
    fetch: (async () => new Response(JSON.stringify(body))) as typeof fetch,
  });

describe("admin HTTP shapes", () => {
  it("metrics() exposes the counters", async () => {
    const m = await client(shapes.metricsSnapshot).metrics();
    expect([m.ttlExpiredTotal, m.presenceTtlExpiriesTotal]).toEqual([46, 55]);
  });

  it("getSlowQueries() exposes the stage timings", async () => {
    const r = await client({
      queries: [shapes.slowQueryEntry],
      thresholdMs: 1,
      capacity: 2,
    }).getSlowQueries();
    const q = r.queries[0];
    expect([q?.authStageUs, q?.rateLimitStageUs, q?.schemaStageUs]).toEqual([11, 12, 13]);
  });
});
