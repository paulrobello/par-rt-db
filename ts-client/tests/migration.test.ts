import { describe, expect, it } from "vitest";
import { InMemoryRtDbClient } from "../src/in_memory/index.js";
import { Migration } from "../src/migration.js";
import { mutation } from "../src/mutation.js";
import type { IndexJson, SchemaJson, TableJson } from "../src/protocol.js";
import { defineSchema, defineTable, t } from "../src/schema.js";

describe("Migration builder", () => {
  it("builds every directive with the exact wire shape (op tag, camelCase, cast casing)", () => {
    const req = new Migration()
      .renameField("users", "name", "fullName")
      .renameTable("old", "new")
      .changeType("users", "age", { type: "string" }, "toString")
      .dropField("users", "legacy")
      .dropTable("gone")
      .dropIndex("users", "by_email")
      .setDefault("users", "role", "member")
      .evalExpr("users", "upper", "upper(doc->>'name')", "doc ? 'name'")
      .dryRun()
      .build();

    expect(req).toEqual({
      directives: [
        { op: "renameField", table: "users", from: "name", to: "fullName" },
        { op: "renameTable", from: "old", to: "new" },
        {
          op: "changeType",
          table: "users",
          field: "age",
          to: { type: "string" },
          cast: "toString",
        },
        { op: "dropField", table: "users", field: "legacy" },
        { op: "dropTable", name: "gone" },
        { op: "dropIndex", table: "users", name: "by_email" },
        { op: "setDefault", table: "users", field: "role", value: "member" },
        {
          op: "evalExpr",
          table: "users",
          set: "upper",
          expr: "upper(doc->>'name')",
          where: "doc ? 'name'",
        },
      ],
      dryRun: true,
    });
  });

  it("preserves directive order across chained calls", () => {
    const { directives } = new Migration()
      .dropField("t", "a")
      .renameField("t", "b", "c")
      .setDefault("t", "d", 1)
      .build();
    expect(directives.map((d) => d.op)).toEqual(["dropField", "renameField", "setDefault"]);
  });

  it("aliases evalExpr's where_clause as `where` on the wire", () => {
    const [d] = new Migration().evalExpr("t", "f", "expr", "cond").build().directives;
    expect(d).toMatchObject({ op: "evalExpr", where: "cond" });
    expect(d).not.toHaveProperty("whereClause");
  });

  it("omits evalExpr.where when no where clause is given", () => {
    const [d] = new Migration().evalExpr("t", "f", "expr").build().directives;
    expect(d).not.toHaveProperty("where");
  });

  it("includes changeType.default only when supplied", () => {
    const withDefault = new Migration()
      .changeType("t", "f", { type: "number" }, "toNumber", 0)
      .build().directives[0];
    expect(withDefault).toMatchObject({ default: 0 });
    const withoutDefault = new Migration()
      .changeType("t", "f", { type: "number" }, "toNumber")
      .build().directives[0];
    expect(withoutDefault).not.toHaveProperty("default");
  });

  it("emits the camelCase cast literals verbatim", () => {
    const casts = ["toString", "toNumber", "toInt64", "toBoolean"] as const;
    for (const cast of casts) {
      const [d] = new Migration().changeType("t", "f", { type: "string" }, cast).build().directives;
      expect(d).toMatchObject({ cast });
    }
  });

  it("sets dryRun false until .dryRun() flips it", () => {
    expect(new Migration().build().dryRun).toBe(false);
    expect(new Migration().dryRun().build().dryRun).toBe(true);
  });

  it("builds an empty directive list when nothing is chained", () => {
    expect(new Migration().build().directives).toEqual([]);
  });

  it("build() does not leak the internal array (mutation-safe)", () => {
    const m = new Migration().renameField("t", "a", "b");
    const first = m.build();
    first.directives.push({ op: "dropTable", name: "x" });
    const second = m.build();
    expect(second.directives).toHaveLength(1);
  });
});

describe("InMemoryRtDbClient migrate — setDefault counter and trgm limit", () => {
  const wide = Object.fromEntries(Array.from({ length: 33 }, (_, i) => [`f${i}`, t.string()]));

  it("does not turn trgm on for a search index over 32 fields", () => {
    const schema = defineSchema({
      docs: defineTable(wide).searchIndex("s", Object.keys(wide) as [string, ...string[]]),
    });
    const c = new InMemoryRtDbClient();
    c.pushSchema(schema);
    c.pushSchema(schema);
    const stored = c.migrate({ directives: [], dryRun: true }).schema;
    expect(stored.tables.docs?.indexes?.[0]?.trgm).toBeFalsy();
  });
});

describe("InMemoryRtDbClient migrate — setDefault counter with no successor", () => {
  it.each([true, false])("refuses it and keeps no row changed (dryRun %s)", async (dryRun) => {
    const client = new InMemoryRtDbClient();
    client.pushSchema(defineSchema({ docs: defineTable({ name: t.string() }) }));
    await client.mutate({ steps: [{ op: "insert", table: "docs", doc: { name: "a" } }] });
    client.pushSchema(
      defineSchema({
        docs: defineTable({ name: t.string(), no: t.int64() }).autoIncrementField("no"),
      }),
    );
    const request = new Migration().setDefault("docs", "no", "9223372036854775807").build();
    expect(() => client.migrate({ ...request, dryRun })).toThrow(
      "setDefault on 'docs.no' leaves a value",
    );
    const docs = (await client.query({ json: { table: "docs" } })) as Record<string, unknown>[];
    expect(docs[0]).not.toHaveProperty("no");
  });
});

describe("push authorize check across index changes (r3-sql-schema-04)", () => {
  const plain = {
    tables: {
      items: {
        fields: {
          k: {
            type: "union",
            variants: [
              { type: "literal", value: "a" },
              { type: "literal", value: "b" },
            ],
          },
        },
        indexes: [],
        authorize: { op: "eq", field: "k", value: 5 },
      },
    },
  } as unknown as SchemaJson;
  const indexed = {
    tables: {
      items: {
        fields: {
          k: {
            type: "union",
            variants: [
              { type: "literal", value: "a" },
              { type: "literal", value: "b" },
            ],
          },
        },
        indexes: [{ name: "by_k", fields: ["k"] }],
        authorize: { op: "eq", field: "k", value: 5 },
      },
    },
  } as unknown as SchemaJson;

  it("checks an unchanged rule again when an index is added", () => {
    const c = new InMemoryRtDbClient();
    c.pushSchema(plain);
    expect(() => c.pushSchema(indexed)).toThrow(/does not fit its fields/);
  });

  it("keeps accepting a database that already holds the broken rule", () => {
    const c = new InMemoryRtDbClient();
    (c as unknown as { schema: SchemaJson }).schema = structuredClone(indexed);
    const more = structuredClone(indexed);
    more.tables.items?.indexes?.push({ name: "by_k2", fields: ["k"] });
    c.pushSchema(indexed);
    c.pushSchema(more);
  });
});

describe("InMemoryRtDbClient — long onDelete cascade chain (r3-lifecycle-01)", () => {
  it("removes every level when the root of a 9,900-level chain is deleted", async () => {
    const c = new InMemoryRtDbClient();
    c.pushSchema(
      defineSchema({
        nodes: defineTable({
          parent: t.optional(t.id("nodes", { onDelete: "cascade" })),
        }).index("by_parent", ["parent"]),
      }),
    );
    // Planted directly: each insert through the client snapshots the table.
    const rows = (
      c as unknown as { rowsFor(table: string): Map<string, Record<string, unknown>> }
    ).rowsFor("nodes");
    for (let level = 0; level < 9_900; level++) {
      const id = `n${level}`;
      const doc = level > 0 ? { parent: `n${level - 1}` } : {};
      rows.set(id, { id, doc, version: 1, createdAt: level });
    }

    await c.mutate(mutation().delete("nodes", "n0").build());

    expect(rows.size).toBe(0);
  }, 600_000);
});

describe("InMemoryRtDbClient push — table column limit (r4-sql-schema-04)", () => {
  // Postgres refuses a table past 1600 columns at CREATE TABLE, so the push
  // refuses the schema first: the four fixed columns, one per indexed field,
  // one generated column per search or vector index, and `deleted_at` under
  // softDelete.
  function wideTable(indexed: number, softDelete: boolean, extra: IndexJson[] = []): TableJson {
    const names = Array.from({ length: indexed }, (_, i) => `f${i}`);
    const fields: TableJson["fields"] = { v: { type: "vector", dimensions: 2 } };
    for (const name of names) fields[name] = { type: "string" };
    const indexes: IndexJson[] = [];
    for (let start = 0; start < indexed; start += 31) {
      indexes.push({ name: `by${start / 31}`, fields: names.slice(start, start + 31) });
    }
    return {
      fields,
      indexes: [...indexes, ...extra],
      ...(softDelete ? { softDelete: true } : {}),
    };
  }
  const search: IndexJson = { name: "s", fields: ["f0"], search: true };
  const vector: IndexJson = { name: "by_v", fields: ["v"], vector: { dimensions: 2 } };
  const push = (table: TableJson) => new InMemoryRtDbClient().pushSchema({ tables: { t: table } });

  it("takes a table of exactly 1600 columns", () => {
    // 4 fixed + 1596 indexed = 1600, and `deleted_at` is a column too.
    expect(() => push(wideTable(1596, false))).not.toThrow();
    expect(() => push(wideTable(1595, true))).not.toThrow();
  });

  it("refuses a table past 1600 columns, naming the table, the count and the limit", () => {
    const over = (table: TableJson, columns: number) =>
      expect(() => push(table)).toThrow(`table 't': at most 1600 columns (counted ${columns})`);
    over(wideTable(1597, false), 1601);
    over(wideTable(1596, true), 1601);
    // Each search index's tsvector column and each vector index's column count.
    over(wideTable(1596, false, [search]), 1601);
    over(wideTable(1596, false, [vector]), 1601);
  });
});
