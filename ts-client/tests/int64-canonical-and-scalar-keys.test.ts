import { describe, expect, it } from "vitest";
import { RtDbError } from "../src/errors.js";
import { InMemoryRtDbClient } from "../src/in_memory/index.js";
import { isInt64String } from "../src/in_memory/validate.js";
import type { SchemaJson } from "../src/protocol.js";

function client(): InMemoryRtDbClient {
  return new InMemoryRtDbClient({ now: () => 1700000000000, random: () => 0 });
}

function codeOf(fn: () => unknown): string | undefined {
  try {
    fn();
  } catch (e) {
    return e instanceof RtDbError ? e.code : "NOT_RT_DB_ERROR";
  }
  return undefined;
}

describe("isInt64String canonical spelling (RT-052)", () => {
  it.each(["0", "5", "-5", "9223372036854775807", "-9223372036854775808"])("accepts %j", (v) => {
    expect(isInt64String(v)).toBe(true);
  });

  it.each([
    "+5",
    "+0",
    "005",
    "00",
    "-0",
    "-00",
    "-05",
    " 5",
    "5 ",
    "",
    "-",
    "9223372036854775808",
    "-9223372036854775809",
    "1.0",
  ])("rejects %j", (v) => {
    expect(isInt64String(v)).toBe(false);
  });

  it("rejects non-strings", () => {
    expect(isInt64String(5)).toBe(false);
    expect(isInt64String(null)).toBe(false);
  });
});

describe("int64 insert rejects non-canonical spellings (RT-052)", () => {
  const schema: SchemaJson = {
    tables: {
      counters: {
        fields: { name: { type: "string" }, total: { type: "int64" } },
        indexes: [{ name: "by_name", fields: ["name"] }],
      },
    },
  };

  it.each(["+5", "005", "-0", " 5", "5 "])("insert of %j is SCHEMA_VIOLATION", async (bad) => {
    const c = client();
    c.pushSchema(schema);
    await expect(
      c.mutate({ steps: [{ op: "insert", table: "counters", doc: { name: "a", total: bad } }] }),
    ).rejects.toMatchObject({ code: "SCHEMA_VIOLATION" });
  });

  it.each(["0", "5", "-5", "9223372036854775807", "-9223372036854775808"])(
    "insert of %j succeeds",
    async (good) => {
      const c = client();
      c.pushSchema(schema);
      await c.mutate({
        steps: [{ op: "insert", table: "counters", doc: { name: "a", total: good } }],
      });
    },
  );
});

describe("scalar field types reject unknown keys at push (RT-066)", () => {
  const scalars = ["string", "number", "boolean", "null", "int64", "bytes", "any"] as const;

  function schemaWith(field: unknown): SchemaJson {
    return {
      tables: {
        things: {
          fields: { name: { type: "string" }, f: field },
          indexes: [{ name: "by_name", fields: ["name"] }],
        },
      },
    } as SchemaJson;
  }

  it.each(scalars)("%s with an extra key is BAD_REQUEST naming the key", (tag) => {
    const c = client();
    let message = "";
    const code = codeOf(() => {
      try {
        c.pushSchema(schemaWith({ type: tag, optional: true }));
      } catch (e) {
        message = (e as Error).message;
        throw e;
      }
    });
    expect(code).toBe("BAD_REQUEST");
    expect(message).toContain("optional");
  });

  it.each(scalars)("%s nested in optional/array/record/union/object is checked", (tag) => {
    const bad = { type: tag, bogus: 1 };
    const wrappers = [
      { type: "optional", inner: bad },
      { type: "array", element: bad },
      { type: "record", value: bad },
      { type: "union", variants: [bad] },
      { type: "object", fields: { x: bad } },
    ];
    for (const wrapped of wrappers) {
      expect(codeOf(() => client().pushSchema(schemaWith(wrapped)))).toBe("BAD_REQUEST");
    }
  });

  it("bare scalars and compound shapes still push", () => {
    const c = client();
    c.pushSchema(
      schemaWith({
        type: "object",
        fields: {
          a: { type: "optional", inner: { type: "int64" } },
          b: { type: "array", element: { type: "string" } },
          c: { type: "record", value: { type: "any" } },
          d: { type: "vector", dimensions: 3 },
          e: { type: "id", table: "things" },
          g: { type: "literal", value: "x" },
        },
      }),
    );
    for (const tag of scalars) {
      client().pushSchema(schemaWith({ type: tag }));
    }
  });

  it("a changeType migration target with an extra key is BAD_REQUEST", () => {
    const c = client();
    c.pushSchema(schemaWith({ type: "string" }));
    const code = codeOf(() =>
      c.migrate({
        directives: [
          {
            op: "changeType",
            table: "things",
            field: "f",
            to: { type: "int64", optional: true },
            cast: "toInt64",
          },
        ],
        dryRun: true,
      } as never),
    );
    expect(code).toBe("BAD_REQUEST");
  });
});
