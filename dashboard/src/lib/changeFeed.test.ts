import { describe, expect, it, vi } from "vitest";
import type { ChangeFeedResponse, ChangeOp, RtDbAdminClient } from "@parcom/par-rt-db";
import { HISTORY_SCAN_LIMIT, documentBody, diffDocuments, loadDocumentHistory } from "./changeFeed";

// Document-history scan (DocumentHistoryPanel): pages the change feed, filters
// to the one document, caps the scan, and diffs consecutive versions.

function op(over: Partial<ChangeOp> & { seq: number }): ChangeOp {
  return {
    logId: "log-1",
    db: "db1",
    table: "docs",
    docId: "doc-1",
    kind: "patch",
    doc: null,
    ts: 1,
    ...over,
  } as ChangeOp;
}

function page(over: {
  ops: ChangeOp[];
  nextSeq: number;
  logId?: string;
  head?: number;
}): ChangeFeedResponse {
  return {
    logId: over.logId ?? "log-1",
    head: over.head ?? 100,
    ops: over.ops,
    nextSeq: over.nextSeq,
  } as ChangeFeedResponse;
}

function makeClient(pages: ChangeFeedResponse[]) {
  const adminChanges = vi.fn<() => Promise<ChangeFeedResponse>>().mockImplementation(async () => {
    if (pages.length === 0) throw new Error("unexpected extra page fetch");
    return pages.shift() as ChangeFeedResponse;
  });
  return { adminChanges } as unknown as RtDbAdminClient;
}

describe("documentBody", () => {
  it("strips the four system fields and keeps user data", () => {
    expect(
      documentBody({ _id: "d1", _creationTime: 1, _version: 2, _deletedAt: null, name: "x" }),
    ).toEqual({ name: "x" });
  });
});

describe("diffDocuments", () => {
  it("ignores system fields and diffs added/removed/changed user fields", () => {
    const diffs = diffDocuments(
      { _id: "d1", name: "old", gone: 1 },
      { _id: "d1", name: "new", added: true },
    );
    expect(diffs.map((d) => `${d.field}:${d.kind}`)).toEqual([
      "added:added",
      "gone:removed",
      "name:changed",
    ]);
  });

  it("treats equal nested objects as unchanged regardless of key order", () => {
    expect(diffDocuments({ meta: { a: 1, b: [1, 2] } }, { meta: { b: [1, 2], a: 1 } })).toEqual([]);
  });

  it("distinguishes changed from added on deep inequality", () => {
    const diffs = diffDocuments({ meta: { a: 1 } }, { meta: { a: 2 } });
    expect(diffs).toHaveLength(1);
    expect(diffs[0].kind).toBe("changed");
  });
});

describe("loadDocumentHistory", () => {
  const signal = new AbortController().signal;

  it("pages the feed until head and keeps only this document's ops", async () => {
    const client = makeClient([
      page({ ops: [op({ seq: 1, docId: "doc-1" }), op({ seq: 2, docId: "other" })], nextSeq: 60 }),
      page({ ops: [op({ seq: 61, docId: "doc-1" })], nextSeq: 100 }),
    ]);
    const history = await loadDocumentHistory(client, "db1", "docs", "doc-1", signal);
    expect(history.entries.map((e) => e.seq)).toEqual([1, 61]);
    expect(history.skipped).toBeNull();
    expect(history.scanned).toBe(3);
    expect(client.adminChanges).toHaveBeenNthCalledWith(1, "db1", {
      // A trimmed log answers 410 for position 0, so the first page names none.
      table: "docs",
      limit: 500,
    });
    expect(client.adminChanges).toHaveBeenNthCalledWith(2, "db1", {
      since: 60,
      table: "docs",
      limit: 500,
    });
  });

  it("reports a skipped range when the two scans cannot reach the head", async () => {
    const pages: ChangeFeedResponse[] = [];
    for (let i = 0; i < HISTORY_SCAN_LIMIT / 500; i++) {
      const ops = Array.from({ length: 500 }, (_, n) => op({ seq: i * 500 + n + 1 }));
      pages.push(page({ ops, nextSeq: (i + 1) * 500, head: 6000 }));
    }
    // The second scan starts at 20000 - 5000, past the first one's cursor.
    for (const p of pages) p.head = 20_000;
    for (let i = 0; i < HISTORY_SCAN_LIMIT / 500; i++) {
      pages.push(page({ ops: [], nextSeq: 15_000 + (i + 1) * 500, head: 20_000 }));
    }
    const history = await loadDocumentHistory(makeClient(pages), "db1", "docs", "doc-1", signal);
    expect(history.skipped).toEqual({ from: 5001, to: 15_000 });
  });

  it("keeps paging when the server cuts pages short of the op cap", async () => {
    const pages = Array.from({ length: 20 }, (_, i) =>
      page({ ops: [op({ seq: i + 1 })], nextSeq: i + 1, head: 20 }),
    );
    const history = await loadDocumentHistory(makeClient(pages), "db1", "docs", "doc-1", signal);
    expect(history.scanned).toBe(20);
    expect(history.skipped).toBeNull();
  });

  it("rejects when the database is recreated mid-scan (logId changes)", async () => {
    const client = makeClient([
      page({ ops: [], nextSeq: 60 }),
      page({ ops: [], nextSeq: 100, logId: "log-2" }),
    ]);
    await expect(loadDocumentHistory(client, "db1", "docs", "doc-1", signal)).rejects.toThrow(
      "database was recreated",
    );
  });

  it("rejects when the change-feed cursor does not advance", async () => {
    const client = makeClient([page({ ops: [], nextSeq: 0 })]);
    await expect(loadDocumentHistory(client, "db1", "docs", "doc-1", signal)).rejects.toThrow(
      "cursor did not advance",
    );
  });

  it("throws AbortError when the signal is already aborted", async () => {
    const client = makeClient([]);
    const ctl = new AbortController();
    ctl.abort();
    await expect(loadDocumentHistory(client, "db1", "docs", "doc-1", ctl.signal)).rejects.toThrow(
      "Aborted",
    );
  });
});

describe("loadDocumentHistory past the scan limit", () => {
  const signal = new AbortController().signal;

  /** A log of `head` ops of one table: doc-1 is written at `writes`. */
  function logClient(head: number, writes: number[]) {
    const adminChanges = vi.fn(async (_db: string, o: { since?: number; limit: number }) => {
      const since = o.since ?? 0;
      const nextSeq = Math.min(head, since + o.limit);
      const ops = Array.from({ length: nextSeq - since }, (_, i) => {
        const seq = since + i + 1;
        return op({ seq, docId: writes.includes(seq) ? "doc-1" : "other" });
      });
      return page({ ops, nextSeq, head });
    });
    return { adminChanges, client: { adminChanges } as unknown as RtDbAdminClient };
  }

  it("continues to the head when the rest fits in one more scan", async () => {
    const { client } = logClient(5002, [1, 5002]);
    const history = await loadDocumentHistory(client, "db1", "docs", "doc-1", signal);
    expect(history.entries.map((e) => e.seq)).toEqual([1, 5002]);
    expect(history.skipped).toBeNull();
    expect(history.scanned).toBe(5002);
  });

  it("scans the newest ops and reports the range it skipped", async () => {
    const { client, adminChanges } = logClient(20000, [1, 9000, 15001, 20000]);
    const history = await loadDocumentHistory(client, "db1", "docs", "doc-1", signal);
    expect(history.entries.map((e) => e.seq)).toEqual([1, 15001, 20000]);
    expect(history.skipped).toEqual({ from: 5001, to: 15000 });
    expect(history.scanned).toBe(2 * HISTORY_SCAN_LIMIT);
    expect(adminChanges).toHaveBeenCalledTimes(20);
  });
});
