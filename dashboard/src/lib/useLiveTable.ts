import { RtDbClient } from "@parcom/par-rt-db";
import { useEffect, useRef, useState } from "react";
import { useAdmin } from "./admin";
import { toErrorMessage } from "./errors";
import { useSession } from "./session";

export interface Doc {
  _id: string;
  _creationTime: number;
  _version: number;
  [k: string]: unknown;
}

export interface LiveTableValue {
  docs: Doc[];
  loading: boolean;
  error: string | null;
  /** true = true realtime over /sync (OAuth); false = stream-driven refresh with polling fallback. */
  live: boolean;
  /** Ids of soft-deleted rows; populated only when `includeDeleted` is on. */
  deletedIds: ReadonlySet<string>;
  refresh: () => Promise<void>;
}

/**
 * Live document table. OAuth admins subscribe over `/sync` (true realtime, the
 * admin bypass yields every row). Non-OAuth admins refresh off the `/admin/stream`
 * op feed — every durable write arrives as an `{db, table}` event, so a matching
 * op triggers a refresh within the stream's push latency instead of a blind 2s
 * poll. The 2s poll stays as a reconnect fallback: when the stream reports
 * anything other than `"connected"`, the interval arms so a dropped socket
 * doesn't silently stale the view (ARC-123).
 */
export function useLiveTable(
  db: string,
  table: string,
  order: "asc" | "desc",
  take: number,
  includeDeleted = false,
): LiveTableValue {
  const { client: admin, ops, connection } = useAdmin();
  const { method } = useSession();
  const [docs, setDocs] = useState<Doc[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  // /sync cannot carry the admin-only includeDeleted flag, so that view always
  // takes the admin polling path.
  const live = method === "oauth" && !includeDeleted;
  const [deletedIds, setDeletedIds] = useState<ReadonlySet<string>>(new Set());
  const refresh = useRef<() => Promise<void>>(async () => {});
  // High-water mark over the `ops` array (newest-first): the feed's own dedup
  // key `{feedEpoch, seq}`. `ts` cannot serve, because every op of one
  // transaction carries the same `ts`. The feed replays its ring after a
  // reconnect, so a frame at or below the mark is one already handled.
  const lastSeen = useRef<{ feedEpoch: string; seq: number } | null>(null);

  useEffect(() => {
    const query = { table, order, take };
    if (live) {
      // SEC-001 phase 2: cookie mode — no `getToken`. The browser's HttpOnly
      // `rtdb_session` cookie authenticates the /sync WS upgrade.
      const rtdb = new RtDbClient({
        url: window.location.origin,
        db,
      });
      rtdb.connect();
      const unsub = rtdb.subscribe<Doc[]>(
        { json: query },
        (value) => {
          setDocs(value);
          setLoading(false);
          setError(null);
        },
        // Only a refusal that ends the subscription arrives here.
        (e) => {
          setError(toErrorMessage(e));
          setLoading(false);
        },
      );
      refresh.current = async () => {
        /* /sync pushes automatically; no manual refresh needed */
      };
      return () => {
        unsub();
        rtdb.close();
      };
    }

    let cancelled = false;
    // Polls overlap and answer in any order: apply one only if it is newer than
    // the last applied. Requiring the newest would show nothing on a server
    // slower than the fallback interval.
    let issued = 0;
    let applied = 0;
    const poll = async () => {
      const n = ++issued;
      const supersedes = () => !cancelled && n > applied;
      try {
        const r = (await admin.adminQuery(db, query, { includeDeleted })) as Doc[];
        // The server does not stamp deleted rows in the result. The live-only
        // window of the same size is a superset of the live rows in the mixed
        // window (same order), so ids missing from it are the soft-deleted ones.
        const deleted = new Set<string>();
        if (includeDeleted) {
          const liveRows = (await admin.adminQuery(db, query)) as Doc[];
          const liveIds = new Set(liveRows.map((d) => d._id));
          for (const d of r) if (!liveIds.has(d._id)) deleted.add(d._id);
        }
        if (supersedes()) {
          applied = n;
          setDocs(r);
          setDeletedIds(deleted);
          setError(null);
          setLoading(false);
        }
      } catch (e) {
        if (supersedes()) {
          applied = n;
          setError(toErrorMessage(e));
          setLoading(false);
        }
      }
    };
    refresh.current = poll;
    poll();

    // Reconnect fallback: poll on a 2s cadence ONLY while the stream is not
    // connected. When it is connected, the ops-watcher below drives refreshes
    // and this interval stays off (no redundant fetches). Each transition into
    // a non-connected state re-runs this effect (connection is a dep) and arms
    // the fallback; transition back to connected stops it and re-polls once.
    if (connection !== "connected") {
      const timer = setInterval(poll, 2000);
      return () => {
        cancelled = true;
        clearInterval(timer);
      };
    }
    return () => {
      cancelled = true;
    };
  }, [admin, db, table, order, take, live, connection, includeDeleted]);

  // Stream-driven refresh for the non-live path: when a fresh op frame matches
  // this table, re-poll. Scanned from the newest end back to the high-water
  // mark so a burst of writes triggers exactly one refresh, not one per event.
  useEffect(() => {
    if (live) return;
    if (!ops || ops.length === 0) {
      // An empty feed is still a position: the next frame is news.
      lastSeen.current = { feedEpoch: "", seq: 0 };
      return;
    }
    const { feedEpoch } = ops[0];
    const mark = lastSeen.current;
    const floor = mark?.feedEpoch === feedEpoch ? mark.seq : 0;
    let seq = floor;
    let match = false;
    for (const op of ops) {
      if (op.feedEpoch !== feedEpoch || op.seq <= floor) break;
      seq = Math.max(seq, op.seq);
      if (op.db === db && op.table === table) match = true;
    }
    lastSeen.current = { feedEpoch, seq };
    // A mount onto a feed that already holds ops only sets the mark: the
    // mount-time poll above already loaded fresh data.
    if (match && mark) void refresh.current();
  }, [ops, db, table, live]);

  return { docs, loading, error, live, deletedIds, refresh: () => refresh.current() };
}
