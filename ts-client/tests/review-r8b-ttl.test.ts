/** A TTL expiry is one transaction per expired row, as on the server. */
import { describe, expect, it } from "vitest";
import { InMemoryRtDbClient } from "../src/in_memory/index.js";

const id = (table: string, onDelete: string) => ({
  type: "optional",
  inner: { type: "id", table, onDelete },
});
const child = (onDelete: string) => ({
  fields: { parent: id("parent", onDelete) },
  indexes: [{ name: "by_parent", fields: ["parent"] }],
});
const schema = {
  tables: {
    parent: {
      fields: { at: { type: "number" } },
      indexes: [{ name: "by_at", fields: ["at"] }],
      ttl: { field: "at" },
    },
    aItems: child("cascade"),
    bNotes: child("setNull"),
    zLocks: child("restrict"),
  },
} as any;

async function make() {
  const c = new InMemoryRtDbClient({ now: () => 1_000, random: () => 0 });
  c.pushSchema(schema);
  const insert = async (table: string, doc: Record<string, unknown>) => {
    const [res] = await c.mutate({ steps: [{ op: "insert", table, doc }] } as any);
    return (res as { id: string }).id;
  };
  const get = async (table: string, key: string) =>
    (await c.query({ json: { table, get: key } } as any)) as any;
  return { c, insert, get };
}

describe("TTL expiry blocked by a restrict child", () => {
  it("deletes and changes nothing for that parent, and reaps the others", async () => {
    const { c, insert, get } = await make();
    const held = await insert("parent", { at: 2_000 });
    const item = await insert("aItems", { parent: held });
    const note = await insert("bNotes", { parent: held });
    await insert("zLocks", { parent: held });
    const control = await insert("parent", { at: 2_000 });
    const before = await get("bNotes", note);
    const seen: unknown[] = [];
    c.subscribe({ json: { table: "aItems", get: item } } as any, (v) => seen.push(v));

    expect(c.tick(3_000)).toBe(1);

    expect(await get("parent", held)).not.toBeNull();
    expect(await get("aItems", item)).not.toBeNull();
    expect(await get("bNotes", note)).toEqual(before);
    expect(await get("parent", control)).toBeNull();
    expect(seen.every((v) => v !== null)).toBe(true);
  });

  it("keeps the progress of a cascade that hit the row budget", async () => {
    const { c, insert, get } = await make();
    const big = await insert("parent", { at: 2_000 });
    await c.mutate({
      steps: Array.from({ length: 1_000 }, () => ({
        op: "insert",
        table: "aItems",
        doc: { parent: big },
      })),
    } as any);
    for (let i = 0; i < 10; i++) {
      await c.mutate({
        steps: Array.from({ length: 1_000 }, () => ({
          op: "insert",
          table: "aItems",
          doc: { parent: big },
        })),
      } as any);
    }
    const count = () => c.query({ json: { table: "aItems", count: true } } as any);
    const other = await insert("parent", { at: 2_500 });

    // The budget is per expired row, so the second parent still goes.
    expect(c.tick(3_000)).toBe(1);
    expect(await get("parent", big)).not.toBeNull();
    expect(await get("parent", other)).toBeNull();
    expect(await count()).toBe(1_001);
    expect(c.tick(3_000)).toBe(1);
    expect(await get("parent", big)).toBeNull();
  });
});
