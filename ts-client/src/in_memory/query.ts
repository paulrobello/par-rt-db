/**
 * Query engine for the in-memory harness (mirrors
 * `rust-client/src/in_memory/query.rs`): the `executeQuery` dispatcher, the
 * per-terminal executors, and the index/cursor/aggregate/search helpers they
 * share.
 *
 * `executeQuery` is a thin dispatcher — combination guards
 * (`checkQueryCombinations`), scan preparation (`prepareScan`), the row scan
 * (`fetchFilteredRows`), the sort (`sortFilteredRows`), then one executor per
 * terminal (`executeGetTerminal`, `executeVectorSearchTerminal`,
 * `executeHybridSearchTerminal`, `executeSearchTerminal`,
 * `executeCountTerminal`, `executeDistinctTerminal`,
 * `executeAggregateTerminal`, `executePaginateTerminal`,
 * `executeCollectTerminal`) — the same decomposition the rust and python
 * engines carry. Table access goes through the lazy `rowsFor` accessor the
 * client core passes in.
 */

import { RtDbError } from "../errors.js";
import { decodeCursor, encodeCursor } from "../pagination.js";
import type {
  AggregateGroupsTruncated,
  AggregateHavingCmp,
  AggregateOp,
  IndexJson,
  Order,
  Paginate,
  PaginatedResultJson,
  QueryJson,
  SearchQuery,
  TableJson,
} from "../protocol.js";
import { QUERY_COMBO_RULES, type QueryComboClause } from "./query-combinations.js";
import type { StoredRow } from "./store.js";
import {
  coerceIndexValue,
  compareStrings,
  evalFilterExpr,
  type FieldMap,
  indexColumnType,
  isInt64String,
  isPlainObject,
  type PgType,
  validateFilter,
} from "./validate.js";

const MAX_TAKE = 4096;

/** SEC-007: hard ceiling on the raw `search.query` text, in UTF-8 bytes.
 * Mirrors server `search::MAX_SEARCH_QUERY_BYTES`. */
const MAX_SEARCH_QUERY_BYTES = 4096;

/** Lowercase a value to FTS-indexable text. Mirrors the text the server feeds
 *  into a search index's generated tsvector for a declared field. */
function ftsStringify(v: unknown): string {
  if (v === null || v === undefined) return "";
  if (typeof v === "string") return v;
  if (typeof v === "number" || typeof v === "boolean") return String(v);
  return JSON.stringify(v);
}

/** Split text into lowercase word tokens — an approximation of the lexemes
 *  `websearch_to_tsquery` produces, close enough for match/no-match test parity.
 *  Stemming/stopwords are deliberately not replicated (a deterministic stand-in
 *  is sufficient; exact `ts_rank` ordering is out of scope for the harness). */
function ftsTokens(s: string): string[] {
  return s.toLowerCase().match(/[a-z0-9]+/g) ?? [];
}

/** One `or`-separated alternative of a websearch-syntax query: the positive
 *  plain terms and phrases that must ALL be present (AND), plus the terms and
 *  phrases that must be absent (`-term` / `-"a phrase"` NOT). A query with no
 *  bare `or` parses to a single alternative. */
interface WebsearchAlt {
  terms: string[];
  phrases: string[][];
  excludedTerms: string[];
  excludedPhrases: string[][];
}

/** Parse `websearch_to_tsquery` syntax (FM-31): quoted phrases ("a b") require
 *  adjacency, a bare case-insensitive `or` (outside quotes) splits alternatives,
 *  `-term`/`-"phrase"` negates, and remaining plain terms stay AND. Constructs
 *  the harness can't express exactly (stemming, stopword dropping, tsquery
 *  precedence between AND/OR) over-approximate — adjacency and exclusion are
 *  the observable behaviors tests pin. */
function parseWebsearchQuery(q: string): WebsearchAlt[] {
  const alts: WebsearchAlt[] = [{ terms: [], phrases: [], excludedTerms: [], excludedPhrases: [] }];
  // `-?` prefix, then either a double-quoted phrase or a bare whitespace-free
  // token. The phrase branch must come first so `-"a b"` stays one token.
  const tokenRe = /(-?)(?:"([^"]*)"|(\S+))/g;
  for (let m = tokenRe.exec(q); m !== null; m = tokenRe.exec(q)) {
    const negated = m[1] === "-";
    if (m[2] !== undefined) {
      const words = ftsTokens(m[2]);
      if (words.length === 0) continue;
      (negated ? alts[alts.length - 1].excludedPhrases : alts[alts.length - 1].phrases).push(words);
    } else if (m[3] !== undefined) {
      const word = m[3].toLowerCase();
      if (word === "or") {
        alts.push({ terms: [], phrases: [], excludedTerms: [], excludedPhrases: [] });
        continue;
      }
      const words = ftsTokens(m[3]);
      if (words.length === 0) continue;
      if (negated) alts[alts.length - 1].excludedTerms.push(...words);
      else alts[alts.length - 1].terms.push(...words);
    }
  }
  return alts;
}

/** True when `phrase` appears in `tokens` as a consecutive run (the adjacency
 *  a quoted websearch phrase requires), case-normalized upstream by ftsTokens. */
function tokensContainRun(tokens: string[], phrase: string[]): boolean {
  if (phrase.length === 0 || tokens.length < phrase.length) return false;
  const last = tokens.length - phrase.length;
  for (let i = 0; i <= last; i++) {
    let ok = true;
    for (let j = 0; j < phrase.length; j++) {
      if (tokens[i + j] !== phrase[j]) {
        ok = false;
        break;
      }
    }
    if (ok) return true;
  }
  return false;
}

function altMatches(alt: WebsearchAlt, docTokens: string[]): boolean {
  for (const t of alt.excludedTerms) if (docTokens.includes(t)) return false;
  for (const p of alt.excludedPhrases) if (tokensContainRun(docTokens, p)) return false;
  for (const t of alt.terms) if (!docTokens.includes(t)) return false;
  for (const p of alt.phrases) if (!tokensContainRun(docTokens, p)) return false;
  if (alt.terms.length + alt.phrases.length === 0) {
    // A pure-negation alternative (`-term` alone) mirrors `!term`: it matches
    // every doc its exclusions don't rule out. A fully empty alternative
    // (stray `or`) matches nothing.
    return alt.excludedTerms.length + alt.excludedPhrases.length > 0;
  }
  return true;
}

/** Server-fixed word bound for harness snippets — mirrors the ts_headline
 *  `MaxWords=35` option the server pins for `snippet: true` (FM-31). */
const SNIPPET_MAX_WORDS = 35;

/** Snippet stand-in for the server's `ts_headline(<mark>, MaxWords=35)`: a
 *  window of ≤35 original-case words around the first matched term (or the
 *  doc's leading words when nothing marks cleanly), each matched term wrapped
 *  in `<mark>…</mark>`. Shape parity only — never byte-compared to Postgres. */
function buildSearchSnippet(source: string, matchTerms: Set<string>): string {
  const words = source.match(/[A-Za-z0-9]+/g) ?? [];
  let first = words.findIndex((w) => matchTerms.has(w.toLowerCase()));
  if (first === -1) first = 0;
  const start = Math.max(0, first - 5);
  return words
    .slice(start, start + SNIPPET_MAX_WORDS)
    .map((w) => (matchTerms.has(w.toLowerCase()) ? `<mark>${w}</mark>` : w))
    .join(" ");
}

/** `null`-sorts-last comparison for one sort key. JS relational ops order
 *  numbers and strings; booleans coerce too. Nulls sort last (asc) / first
 *  (desc, via the caller negating the result) — Postgres's default. When `pg`
 *  is `"int64"`, operands are parsed as `BigInt` so decimal-string values sort
 *  and range numerically (no 2^53 limit) instead of lexicographically. */
function compareIndexValues(a: unknown, b: unknown, pg?: PgType): number {
  const aNull = a === null || a === undefined;
  const bNull = b === null || b === undefined;
  if (aNull && bNull) {
    return 0;
  }
  if (aNull) {
    return 1;
  }
  if (bNull) {
    return -1;
  }
  if (pg === "int64") {
    // Both operands are decimal-string int64 values (validated by
    // `coerceIndexValue` or stored as the canonical form on insert), so the
    // `BigInt()` parse is total — no try/catch needed.
    const an = BigInt(a as string);
    const bn = BigInt(b as string);
    if (an < bn) {
      return -1;
    }
    if (an > bn) {
      return 1;
    }
    return 0;
  }
  if (typeof a === "string" && typeof b === "string") {
    return compareStrings(a, b);
  }
  const av = a as number;
  const bv = b as number;
  if (av < bv) {
    return -1;
  }
  if (av > bv) {
    return 1;
  }
  return 0;
}

/** Applies one aggregate op over a non-empty `values` array. Mirrors the SQL
 *  semantics: SUM/AVG require all entries numeric; MIN/MAX pick the smallest/
 *  largest per `compareIndexValues` so a string field's MIN/MAX matches Postgres
 *  lexicographic ordering, unless `pg === "int64"` in which case both ordering
 *  and numeric reduction parse the decimal strings. SUM/MIN/MAX over an int64
 *  field project through the int64 decimal-string wire convention (the server
 *  casts the aggregate to `::text` — see `is_int64_index_field` in
 *  `server/src/query/terminals.rs`), exact past 2^53 where a JSON number is an
 *  IEEE-754 double. AVG stays a number: a fractional mean has no int64
 *  representation (documented f64 form). A float8 SUM/AVG whose result is not
 *  a finite double raises BAD_REQUEST "value out of range" — the server maps
 *  Postgres 22003 there (RT-014, `server/src/error.rs`). */
function applyAggregate(op: AggregateOp, values: unknown[], pg?: PgType): unknown {
  switch (op) {
    case "count":
      // COUNT(*) over the matching set — consumes no aggregate field, so `pg`
      // is irrelevant and `values` is one entry per counted row.
      return values.length;
    case "sum":
      if (pg === "int64") {
        // Exact decimal-string sum — a `Number` reduce silently rounds past
        // 2^53.
        return values.reduce<bigint>((acc, v) => acc + BigInt(v as string), 0n).toString();
      }
      return assertFiniteAggregate(values.reduce<number>((acc, v) => acc + (v as number), 0));
    case "avg":
      if (pg === "int64") {
        return values.reduce<number>((acc, v) => acc + Number(v), 0) / values.length;
      }
      return assertFiniteAggregate(
        values.reduce<number>((acc, v) => acc + (v as number), 0) / values.length,
      );
    case "min":
      return values.reduce((best, v) => (compareIndexValues(best, v, pg) <= 0 ? best : v));
    case "max":
      return values.reduce((best, v) => (compareIndexValues(best, v, pg) >= 0 ? best : v));
  }
}

/** RT-014: a float8 SUM/AVG whose result is not a finite double fails on the
 *  server (Postgres 22003 → BAD_REQUEST "value out of range") — mirror that
 *  instead of silently shipping Infinity through the wire. */
function assertFiniteAggregate(value: number): number {
  if (!Number.isFinite(value)) {
    throw new RtDbError("BAD_REQUEST", "value out of range");
  }
  return value;
}

/** Resolves an index definition from a table, throwing the server-shaped
 *  `BAD_REQUEST` when the name is unknown. */
export function requireIndex(tableDef: TableJson, name: string): IndexJson {
  const index = tableDef.indexes?.find((idx) => idx.name === name);
  if (!index) {
    throw new RtDbError("BAD_REQUEST", `index '${name}' not found`);
  }
  return index;
}

/** Merges a stored row with its system fields — a port of server `merge_doc`. */
export function mergeDoc(row: StoredRow): Record<string, unknown> {
  return { ...row.doc, _id: row.id, _creationTime: row.createdAt, _version: row.version };
}

/** Everything the row scan needs besides the query itself: the resolved index,
 *  the type-checked eq prefix, and the coerced range bounds. Produced once by
 *  `prepareScan`, consumed by `fetchFilteredRows` / `sortFilteredRows` /
 *  `executePaginateTerminal`. */
interface ScanPlan {
  indexDef: IndexJson | null;
  typedEq: unknown[];
  rangeField: string | null;
  rangeFieldPg: PgType | null;
  gt: unknown;
  gte: unknown;
  lt: unknown;
  lte: unknown;
}

/** The always-included system fields — listing one in a `fields` projection is
 *  an accepted no-op (server `validate_projection`'s `SYSTEM_FIELDS`). */
const PROJECTION_SYSTEM_FIELDS = new Set(["_id", "_creationTime", "_version"]);

/** Validate a `fields` projection against the table: every name must be a
 *  declared field, one of the lookup aliases (admitted only when the query
 *  carries lookups — the aliases are synthetic result fields, the same class
 *  as `_searchSnippet`), or one of the system fields (`_id`/`_creationTime`/
 *  `_version` — always included, so listing them is an allowed no-op).
 *  Anything else is `BAD_REQUEST` at compile time, the same gate the server
 *  runs in `compile_query` (and `/explain`). */
function validateProjection(tableDef: TableJson, fields: string[], lookupAliases: string[]): void {
  for (const name of fields) {
    if (
      PROJECTION_SYSTEM_FIELDS.has(name) ||
      name in tableDef.fields ||
      lookupAliases.includes(name)
    ) {
      continue;
    }
    throw new RtDbError("BAD_REQUEST", `unknown projection field '${name}'`);
  }
}

// ====== Lookup expansion (mirrors server `query::lookup`) ======

/** At most 4 lookups per query; a fifth is `BAD_REQUEST`. */
const MAX_LOOKUPS = 4;
/** Hard max of a `LookupSpec.cap`; above is `BAD_REQUEST` at compile time. */
const MAX_LOOKUP_CAP = 1000;
/** Default per-parent joined-row cap for an id-ARRAY lookup. */
const DEFAULT_LOOKUP_CAP = 100;
/** Ceiling on total joined rows per execution; truncation proceeds in
 * parent-result order. */
const MAX_JOINED_ROWS = 8192;

/** Compile-time lookup validation (mirrors server `validate_lookups`):
 * unknown lookup table → `NOT_FOUND`; field not declared or not
 * `Id`/`Optional<Id>`/`Array<Id>` → `BAD_REQUEST`; declared `Id.table` ≠
 * lookup `table` → `BAD_REQUEST`; `as` collisions → `BAD_REQUEST`; `cap` >
 * 1000 → `BAD_REQUEST`; > 4 lookups → `BAD_REQUEST`. Returns the aliases the
 * projection gate admits. */
function validateLookups(q: QueryJson, tableFor: (name: string) => TableJson): string[] {
  if (q.lookups === undefined || q.lookups.length === 0) return [];
  if (q.lookups.length > MAX_LOOKUPS) {
    throw new RtDbError("BAD_REQUEST", `at most ${MAX_LOOKUPS} lookups per query`);
  }
  const parentDef = tableFor(q.table);
  const aliases: string[] = [];
  for (const lk of q.lookups) {
    tableFor(lk.table);
    const ty = parentDef.fields[lk.field];
    if (ty === undefined) {
      throw new RtDbError(
        "BAD_REQUEST",
        `lookup field '${lk.field}' is not declared on table '${q.table}'`,
      );
    }
    const tag = (ty as { type: string }).type;
    const inner =
      tag === "id"
        ? ty
        : tag === "optional"
          ? (ty as { inner: { type: string } }).inner
          : tag === "array"
            ? (ty as { element: { type: string } }).element
            : undefined;
    if (inner === undefined || (inner as { type: string }).type !== "id") {
      throw new RtDbError(
        "BAD_REQUEST",
        `lookup field '${lk.field}' must be declared Id, Optional<Id>, or Array<Id>`,
      );
    }
    const declared = (inner as unknown as { table: string }).table;
    if (declared !== lk.table) {
      throw new RtDbError(
        "BAD_REQUEST",
        `lookup field '${lk.field}' declares Id table '${declared}' but the lookup names '${lk.table}'`,
      );
    }
    if (lk.as.startsWith("_")) {
      throw new RtDbError("BAD_REQUEST", `lookup alias '${lk.as}' must not start with '_'`);
    }
    if (lk.as in parentDef.fields) {
      throw new RtDbError("BAD_REQUEST", `lookup alias '${lk.as}' collides with a declared field`);
    }
    if (aliases.includes(lk.as)) {
      throw new RtDbError(
        "BAD_REQUEST",
        `lookup alias '${lk.as}' collides with another lookup alias`,
      );
    }
    if (lk.cap !== undefined && lk.cap > MAX_LOOKUP_CAP) {
      throw new RtDbError("BAD_REQUEST", `lookup cap exceeds maximum of ${MAX_LOOKUP_CAP}`);
    }
    aliases.push(lk.as);
  }
  return aliases;
}

/** Whether the lookup's declared field type makes it array-form. Validation
 *  has already pinned the field to one of the three accepted shapes. */
function isArrayLookup(parentDef: TableJson, field: string): boolean {
  const ty = parentDef.fields[field];
  let tag = (ty as { type: string } | undefined)?.type;
  if (tag === "optional") {
    tag = (ty as { inner: { type: string } }).inner.type;
  }
  return tag === "array";
}

/** Execute-time expansion (mirrors server `expand_lookups`): per lookup,
 *  collect the distinct ids across the result docs, fetch the visible child
 *  rows once (FM-33: stamped rows are invisible), then fan out in memory —
 *  declared id-array order, dangling ids dropped, `cap` truncation, and a
 *  deterministic `MAX_JOINED_ROWS` ceiling in parent-result order. The
 *  in-memory harness models no principal, so joined rows carry no per-row
 *  authorization predicates (the server appends them to its batched fetch). */
function expandLookups(
  result: unknown,
  q: QueryJson,
  tableFor: (name: string) => TableJson,
  rowsFor: (table: string) => Map<string, StoredRow>,
): unknown {
  // Doc references by result shape (mirrors `mapResultDocs`'s routing):
  // mutate-in-place keeps identity, so the caller's result object changes.
  let docs: Record<string, unknown>[];
  if (isPlainObject(result) && Array.isArray(result.docs)) {
    docs = result.docs as Record<string, unknown>[];
  } else if (q.count || q.distinct || q.aggregate !== undefined) {
    docs = [];
  } else if (q.get !== undefined || q.unique || q.first) {
    docs = isPlainObject(result) ? [result] : [];
  } else {
    docs = Array.isArray(result) ? (result as Record<string, unknown>[]) : [];
  }
  const parentDef = tableFor(q.table);
  let budget = MAX_JOINED_ROWS;
  for (const lk of q.lookups ?? []) {
    tableFor(lk.table);
    const arrayForm = isArrayLookup(parentDef, lk.field);
    // Distinct ids across the result set, first-seen order.
    const ids: string[] = [];
    const seen = new Set<string>();
    for (const doc of docs) {
      const v = doc[lk.field];
      if (typeof v === "string") {
        if (!seen.has(v)) {
          seen.add(v);
          ids.push(v);
        }
      } else if (Array.isArray(v)) {
        for (const id of v) {
          if (typeof id === "string" && !seen.has(id)) {
            seen.add(id);
            ids.push(id);
          }
        }
      }
    }
    // One in-memory fetch: visible (non-stamped) child rows by id.
    const childRows = rowsFor(lk.table);
    const fetched = new Map<string, Record<string, unknown>>();
    for (const id of ids) {
      const row = childRows.get(id);
      if (row && row.deletedAt === undefined) {
        fetched.set(id, mergeDoc(row));
      }
    }
    const cap = lk.cap ?? DEFAULT_LOOKUP_CAP;
    for (const doc of docs) {
      const v = doc[lk.field];
      if (typeof v === "string") {
        const joined = budget > 0 ? fetched.get(v) : undefined;
        if (joined !== undefined) budget -= 1;
        doc[lk.as] = joined ?? null;
      } else if (Array.isArray(v)) {
        const out: Record<string, unknown>[] = [];
        for (const id of v) {
          if (out.length >= cap || budget === 0) break;
          if (typeof id === "string") {
            const joined = fetched.get(id);
            if (joined !== undefined) {
              out.push(joined);
              budget -= 1;
            }
          }
        }
        doc[lk.as] = out;
      } else {
        doc[lk.as] = arrayForm ? [] : null;
      }
    }
  }
  return result;
}

/** Map `fn` over every doc of an executed result. The result shape is taken
 *  from the query's terminal (mirroring the server's match over the
 *  `QueryResult` enum), never sniffed from the value — a grouped aggregate's
 *  `[{key,value}]` rows must not be mistaken for a docs array. Doc-less
 *  terminals (`count`/`distinct`/`aggregate`) pass through unchanged, which is
 *  what makes them unaffected by projection by construction. */
function mapResultDocs(result: unknown, q: QueryJson, fn: (doc: unknown) => unknown): unknown {
  if (q.paginate !== undefined) {
    if (isPlainObject(result) && Array.isArray(result.docs)) {
      return { ...result, docs: result.docs.map(fn) };
    }
    return result;
  }
  if (q.count || q.distinct || q.aggregate !== undefined) {
    return result;
  }
  if (q.get !== undefined || q.unique || q.first) {
    return fn(result);
  }
  // collect / search / vectorSearch / hybridSearch: an array of docs.
  return Array.isArray(result) ? result.map(fn) : result;
}

/** Apply a `fields` projection to one doc: keep its `_`-prefixed keys (exactly
 *  the system fields plus synthetics like `_searchSnippet` — user fields can
 *  never be `_`-prefixed, `validateDoc` rejects them at write time) and the
 *  listed user fields; drop every other user field. The rebuild is
 *  delete-free, so key order is preserved and canonical output stays stable
 *  across subscription re-runs. */
function projectDoc(doc: unknown, fields: string[]): unknown {
  if (!isPlainObject(doc)) {
    return doc;
  }
  const out: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(doc)) {
    if (key.startsWith("_") || fields.includes(key)) {
      out[key] = value;
    }
  }
  return out;
}

/** Apply a `Query.fields` projection to an executed result — a port of server
 *  `project_result`. Sorting, cursors, and snippets were computed on the
 *  unprojected rows inside the terminals, so cursors still work and
 *  `_searchSnippet` survives. */
function projectResult(result: unknown, fields: string[], q: QueryJson): unknown {
  return mapResultDocs(result, q, (doc) => projectDoc(doc, fields));
}

/** Strip the volatile `_version` from every doc of an executed result — the
 *  projected-subscription diff's pre-comparison step (a port of server
 *  `diff_canonical`'s stripping half; the caller then canonicalizes).
 *  `_version` bumps on every write, so an unstripped comparison would push on
 *  any member write even when no projected field changed. Pushed payloads
 *  still carry `_version`; only change detection ignores it. */
export function stripVersionForDiff(result: unknown, q: QueryJson): unknown {
  const stripDoc = (doc: unknown): unknown => {
    if (!isPlainObject(doc)) {
      return doc;
    }
    const out: Record<string, unknown> = {};
    for (const [key, value] of Object.entries(doc)) {
      if (key !== "_version") {
        out[key] = value;
      }
    }
    return out;
  };
  return mapResultDocs(result, q, stripDoc);
}

/**
 * One-shot query — same shape as the http client's `query`. Thin dispatcher:
 * guards, standalone terminals, then the shared scan → per-terminal executors.
 * Projection validation runs before every early return so all terminals
 * (including `get`) reject unknown field names, and the projection itself is
 * applied at this one seam — every doc-bearing terminal's rows flow back
 * through here (mirrors server `execute_query`).
 */
export function executeQuery(
  q: QueryJson,
  tableDef: TableJson,
  rowsFor: (table: string) => Map<string, StoredRow>,
  tableFor: (name: string) => TableJson,
): unknown {
  const aliases = validateLookups(q, tableFor);
  if (q.fields !== undefined) {
    validateProjection(tableDef, q.fields, aliases);
  }
  const result = executeUnprojected(q, tableDef, rowsFor);
  const expanded =
    q.lookups !== undefined && q.lookups.length > 0
      ? expandLookups(result, q, tableFor, rowsFor)
      : result;
  return q.fields === undefined ? expanded : projectResult(expanded, q.fields, q);
}

function executeUnprojected(
  q: QueryJson,
  tableDef: TableJson,
  rowsFor: (table: string) => Map<string, StoredRow>,
): unknown {
  const eq = q.eq ?? [];
  const hasRange =
    q.gt !== undefined || q.gte !== undefined || q.lt !== undefined || q.lte !== undefined;

  if (q.get !== undefined) {
    return executeGetTerminal(q, eq, hasRange, rowsFor);
  }

  checkQueryCombinations(q);

  if (q.vectorSearch !== undefined) {
    return executeVectorSearchTerminal(q, tableDef, eq, hasRange, rowsFor);
  }

  if (q.hybridSearch !== undefined) {
    return executeHybridSearchTerminal(q, q.hybridSearch, tableDef, eq, hasRange);
  }

  if (q.search !== undefined) {
    return executeSearchTerminal(q, tableDef, eq, hasRange, rowsFor);
  }

  const plan = prepareScan(q, tableDef, eq, hasRange);
  const filtered = fetchFilteredRows(q, plan, rowsFor, tableDef.fields);

  if (q.count) {
    return executeCountTerminal(filtered);
  }

  if (q.distinct) {
    return executeDistinctTerminal(tableDef, plan.indexDef, plan.typedEq.length, filtered);
  }

  if (q.aggregate !== undefined) {
    return executeAggregateTerminal(q, tableDef, plan.indexDef, plan.typedEq.length, filtered);
  }

  const dir: Order = q.order ?? "asc";
  sortFilteredRows(filtered, tableDef, plan, dir);

  if (q.paginate !== undefined) {
    return executePaginateTerminal(q.paginate, tableDef, filtered, plan, dir);
  }

  return executeCollectTerminal(q, filtered);
}

/** Clauses of `q` present per `wire-corpus/query-combinations.json`'s
 *  canonical clause names (`get`/`index`/`eq`/range bounds/... — see
 *  `./query-combinations.js`). `eq`/`filter` are presence-of-array/object
 *  checks; the boolean terminals (`unique`/`first`/`count`/`distinct`) key
 *  off truthiness like the rest of this engine; everything else is
 *  presence (`!== undefined`). */
function presentQueryCombos(q: QueryJson): Set<QueryComboClause> {
  const present = new Set<QueryComboClause>();
  if (q.get !== undefined) present.add("get");
  if (q.index !== undefined) present.add("index");
  if ((q.eq?.length ?? 0) > 0) present.add("eq");
  if (q.gt !== undefined) present.add("gt");
  if (q.gte !== undefined) present.add("gte");
  if (q.lt !== undefined) present.add("lt");
  if (q.lte !== undefined) present.add("lte");
  if (q.order !== undefined) present.add("order");
  if (q.take !== undefined) present.add("take");
  if (q.unique) present.add("unique");
  if (q.first) present.add("first");
  if (q.count) present.add("count");
  if (q.distinct) present.add("distinct");
  if (q.aggregate !== undefined) present.add("aggregate");
  if (q.paginate !== undefined) present.add("paginate");
  if (q.filter !== undefined) present.add("filter");
  if (q.search !== undefined) present.add("search");
  if (q.vectorSearch !== undefined) present.add("vectorSearch");
  if (q.hybridSearch !== undefined) present.add("hybridSearch");
  if ((q.lookups?.length ?? 0) > 0) present.add("lookups");
  return present;
}

/** Generic table-driven evaluator (ENH-028 phase 2): applies
 *  `QUERY_COMBO_RULES` in declaration order and throws on the first rule a
 *  query violates — `forbid` rejects a query with every listed clause
 *  present, `atMostOne` rejects a query with more than one listed clause
 *  present. Replaces the previous hand-written per-clause `if` ladder;
 *  behavior (error codes) is unchanged, verified by the `query-combo-*`
 *  wire-corpus cases. */
function checkQueryCombinations(q: QueryJson): void {
  const present = presentQueryCombos(q);
  for (const rule of QUERY_COMBO_RULES) {
    if (rule.forbid) {
      if (rule.forbid.every((clause) => present.has(clause))) {
        throw new RtDbError(rule.code, rule.message);
      }
    } else if (rule.atMostOne) {
      const count = rule.atMostOne.reduce((n, clause) => n + (present.has(clause) ? 1 : 0), 0);
      if (count > 1) {
        throw new RtDbError(rule.code, rule.message);
      }
    }
  }
  // Value-cap check, not a clause-combination rule, so it lives outside the
  // `query-combinations.json` table (which only encodes presence/absence
  // shapes, not thresholds on a present value).
  if (q.take !== undefined && q.take > MAX_TAKE) {
    throw new RtDbError("BAD_REQUEST", `take exceeds maximum of ${MAX_TAKE}`);
  }
}

/** Index resolution, eq-prefix binding, range-bound coercion, and one-time
 *  filter validation — everything the row scan needs before touching a row. */
function prepareScan(
  q: QueryJson,
  tableDef: TableJson,
  eq: unknown[],
  hasRange: boolean,
): ScanPlan {
  const indexDef: IndexJson | null = q.index
    ? requireIndex(tableDef, q.index)
    : eq.length > 0
      ? (() => {
          throw new RtDbError("BAD_REQUEST", "eq requires an index");
        })()
      : null;

  // A vector index has no column to order or filter by.
  if (indexDef?.vector !== undefined) {
    throw new RtDbError(
      "BAD_REQUEST",
      `index ${indexDef.name} is a vector index; use vectorSearch`,
    );
  }

  const eqLen = eq.length;
  if (indexDef && eqLen > indexDef.fields.length) {
    throw new RtDbError(
      "BAD_REQUEST",
      `index '${indexDef.name}' expects at most ${indexDef.fields.length} eq value(s), got ${eqLen}`,
    );
  }
  // Type-check each eq prefix bind (server `eq_binds`).
  const typedEq = indexDef
    ? eq.map((value, i) => coerceIndexValue(tableDef, indexDef.fields[i], value))
    : [];

  let rangeField: string | null = null;
  let rangeFieldPg: PgType | null = null;
  if (hasRange) {
    if (!indexDef) {
      throw new RtDbError("BAD_REQUEST", "range bound requires an index");
    }
    if (eqLen >= indexDef.fields.length) {
      throw new RtDbError("BAD_REQUEST", "range bound requires a remaining index field after eq");
    }
    rangeField = indexDef.fields[eqLen];
    rangeFieldPg = indexColumnType(tableDef.fields[rangeField]).pg;
  }

  const gt = q.gt !== undefined && rangeField ? coerceIndexValue(tableDef, rangeField, q.gt) : null;
  const gte =
    q.gte !== undefined && rangeField ? coerceIndexValue(tableDef, rangeField, q.gte) : null;
  const lt = q.lt !== undefined && rangeField ? coerceIndexValue(tableDef, rangeField, q.lt) : null;
  const lte =
    q.lte !== undefined && rangeField ? coerceIndexValue(tableDef, rangeField, q.lte) : null;

  // Validate the filter against the table def once (mirrors server compile_filter).
  if (q.filter) {
    validateFilter(q.filter, tableDef);
  }

  return { indexDef, typedEq, rangeField, rangeFieldPg, gt, gte, lt, lte };
}

/** Row fetch + filter (eq prefix → range → filter hook). FM-33: stamped
 *  (soft-deleted) rows are invisible to every read terminal. `fields` is the
 *  table's declared field map — the filter evaluator's typed-int64 arm keys
 *  off it (ENH-027). */
function fetchFilteredRows(
  q: QueryJson,
  plan: ScanPlan,
  rowsFor: (table: string) => Map<string, StoredRow>,
  fields: FieldMap,
): StoredRow[] {
  const { indexDef, typedEq, rangeField, rangeFieldPg, gt, gte, lt, lte } = plan;
  const eqLen = typedEq.length;
  const filtered: StoredRow[] = [];
  for (const row of rowsFor(q.table).values()) {
    if (row.deletedAt !== undefined) continue; // FM-33: stamped rows are invisible to every read terminal
    if (indexDef) {
      let ok = true;
      for (let i = 0; i < eqLen; i++) {
        const v = row.doc[indexDef.fields[i]];
        if (v === null || v === undefined || v !== typedEq[i]) {
          ok = false;
          break;
        }
      }
      if (!ok) {
        continue;
      }
    }
    if (rangeField) {
      const v = row.doc[rangeField];
      if (v === null || v === undefined) {
        continue;
      }
      if (gt !== null && compareIndexValues(v, gt, rangeFieldPg ?? undefined) <= 0) {
        continue;
      }
      if (gte !== null && compareIndexValues(v, gte, rangeFieldPg ?? undefined) < 0) {
        continue;
      }
      if (lt !== null && compareIndexValues(v, lt, rangeFieldPg ?? undefined) >= 0) {
        continue;
      }
      if (lte !== null && compareIndexValues(v, lte, rangeFieldPg ?? undefined) > 0) {
        continue;
      }
    }
    if (q.filter && !evalFilterExpr(q.filter, row.doc, fields)) {
      continue;
    }
    filtered.push(row);
  }
  return filtered;
}

/** The sort column list every ordered terminal shares: unbound index fields
 *  (after the eq prefix), then `__createdAt`, then `__id`. `sortPgs[i]` is the
 *  storage type of `sortKeys[i]` so the comparator can pick the int64 numeric
 *  path for decimal-string fields. `__createdAt` is a number column; `__id` is
 *  a text column on the server. */
function sortKeysFor(
  tableDef: TableJson,
  indexDef: IndexJson | null,
  eqLen: number,
): { sortKeys: string[]; sortPgs: PgType[] } {
  const sortKeys: string[] = [];
  const sortPgs: PgType[] = [];
  if (indexDef) {
    for (const field of indexDef.fields.slice(eqLen)) {
      sortKeys.push(field);
      sortPgs.push(indexColumnType(tableDef.fields[field]).pg);
    }
  }
  sortKeys.push("__createdAt");
  sortPgs.push("number");
  sortKeys.push("__id");
  sortPgs.push("text");
  return { sortKeys, sortPgs };
}

/** Sorts the filtered set by the shared sort columns in direction `dir`. The
 *  unique `__id` tiebreaker means the order is total — no row is ambiguous
 *  relative to another. */
function sortFilteredRows(
  filtered: StoredRow[],
  tableDef: TableJson,
  plan: ScanPlan,
  dir: Order,
): void {
  const { sortKeys, sortPgs } = sortKeysFor(tableDef, plan.indexDef, plan.typedEq.length);
  filtered.sort((a, b) => {
    for (let i = 0; i < sortKeys.length; i++) {
      const field = sortKeys[i];
      const av = field === "__createdAt" ? a.createdAt : field === "__id" ? a.id : a.doc[field];
      const bv = field === "__createdAt" ? b.createdAt : field === "__id" ? b.id : b.doc[field];
      const cmp = compareIndexValues(av, bv, sortPgs[i]);
      if (cmp !== 0) {
        return dir === "desc" ? -cmp : cmp;
      }
    }
    return 0;
  });
}

/** `get` terminal: point read by id. */
function executeGetTerminal(
  q: QueryJson,
  eq: unknown[],
  hasRange: boolean,
  rowsFor: (table: string) => Map<string, StoredRow>,
): unknown {
  if (
    q.index !== undefined ||
    eq.length > 0 ||
    hasRange ||
    q.order !== undefined ||
    q.take !== undefined ||
    q.unique ||
    q.first ||
    q.count ||
    q.distinct ||
    q.aggregate !== undefined ||
    q.paginate !== undefined ||
    q.filter !== undefined ||
    q.search !== undefined ||
    q.vectorSearch !== undefined ||
    q.hybridSearch !== undefined
  ) {
    throw new RtDbError(
      "BAD_REQUEST",
      "get cannot be combined with index, eq, range bounds, order, take, unique, first, count, distinct, aggregate, paginate, filter, search, or vector search",
    );
  }
  // biome-ignore lint/style/noNonNullAssertion: dispatcher only calls this under q.get !== undefined
  const row = rowsFor(q.table).get(q.get!);
  // FM-33: a soft-deleted row is absent to the get terminal.
  return row && row.deletedAt === undefined ? mergeDoc(row) : null;
}

const VECTOR_SEARCH_MAX_LIMIT = 256;

function requireVectorIndex(tableDef: TableJson, name: string): IndexJson {
  const found = tableDef.indexes?.find((i) => i.name === name && i.vector);
  if (!found) throw new RtDbError("BAD_REQUEST", `vector index '${name}' not found`);
  return found;
}

/** The server's query-vector length check; `terminal` and `noun` are its wording. */
function requireDimensions(
  terminal: string,
  vector: number[],
  index: IndexJson,
  noun: string,
): void {
  const dimensions = index.vector?.dimensions;
  if (vector.length !== dimensions) {
    throw new RtDbError(
      "BAD_REQUEST",
      `${terminal} vector length ${vector.length} != ${noun} '${index.name}' dimensions ${dimensions}`,
    );
  }
}

/** `vectorSearch` terminal: filter-narrowed candidates (in-memory does not
 *  rank by vector distance), optionally paged by `paginate` (ENH-030). */
function executeVectorSearchTerminal(
  q: QueryJson,
  tableDef: TableJson,
  eq: unknown[],
  hasRange: boolean,
  rowsFor: (table: string) => Map<string, StoredRow>,
): unknown {
  if (
    q.index !== undefined ||
    eq.length > 0 ||
    hasRange ||
    q.order !== undefined ||
    q.unique ||
    q.first ||
    q.count ||
    q.distinct ||
    q.aggregate !== undefined ||
    q.filter !== undefined ||
    q.search !== undefined ||
    q.take !== undefined ||
    q.hybridSearch !== undefined
  ) {
    throw new RtDbError("BAD_REQUEST", "vectorSearch cannot be combined with any other terminal");
  }
  // biome-ignore lint/style/noNonNullAssertion: dispatcher only calls this under q.vectorSearch !== undefined
  const vs = q.vectorSearch!;
  const vectorDef = requireVectorIndex(tableDef, vs.index);
  requireDimensions("vectorSearch", vs.vector, vectorDef, "index");
  if (vs.limit < 1 || vs.limit > VECTOR_SEARCH_MAX_LIMIT) {
    throw new RtDbError(
      "BAD_REQUEST",
      `vectorSearch limit must be 1..=${VECTOR_SEARCH_MAX_LIMIT}`,
    );
  }
  // Validate the vector-search-level filter against declared fields once
  // (mirrors server `compile_filter` composed into the vector WHERE) via the
  // SAME evaluator `search` uses. The in-memory replica does not rank by
  // vector distance, so it returns filter-narrowed candidates in insertion
  // order (a deterministic stand-in that exercises the filter path); the
  // real server ranks by the index's distance metric.
  if (vs.filter) {
    validateFilter(vs.filter, tableDef);
  }
  const pool: StoredRow[] = [];
  for (const row of rowsFor(q.table).values()) {
    if (row.deletedAt !== undefined) continue; // FM-33: stamped rows are invisible
    if (vs.filter && !evalFilterExpr(vs.filter, row.doc, tableDef.fields)) {
      continue;
    }
    pool.push(row);
    if (pool.length >= vs.limit) {
      break;
    }
  }
  if (q.paginate !== undefined) {
    // ENH-030. `limit` keeps its unpaginated meaning — the size of the ranked
    // candidate POOL — and `numItems` slices that pool into pages, exactly as
    // on the server. What the harness cannot mirror is the RANKING: it models
    // no pgvector distance, so the pool is the filter-narrowed candidates in
    // insertion order and the page order is the `created_at`/`id` tie-breaker
    // order the server applies BELOW the distance, not a distance ranking.
    // Paging over those two columns alone is a total order (`id` is unique),
    // so pages still never skip or duplicate a row.
    const page = [...pool].sort(compareTiebreakDesc);
    return paginateResult(q.paginate, page, {
      sortKeys: RANKED_TIEBREAK_KEYS,
      sortPgs: RANKED_TIEBREAK_PGS,
      dir: "desc",
      sortValueOf: sortValue,
      toDoc: mergeDoc,
      validateCursor: validateTiebreakCursorValues,
    });
  }
  return pool.map(mergeDoc);
}

/** The text checks `search` and `hybridSearch` share; `terminal` opens the
 *  message. */
function validateQueryText(terminal: string, text: string): void {
  if (text.trim() === "") {
    throw new RtDbError("BAD_REQUEST", `${terminal} query text must not be empty`);
  }
  if (new TextEncoder().encode(text).length > MAX_SEARCH_QUERY_BYTES) {
    throw new RtDbError(
      "BAD_REQUEST",
      `${terminal} query text must be at most ${MAX_SEARCH_QUERY_BYTES} bytes`,
    );
  }
  // Postgres text cannot carry U+0000 (RT-012).
  if (text.includes("\u0000")) {
    throw new RtDbError("BAD_REQUEST", `${terminal} query text must not contain NUL (U+0000)`);
  }
}

/** `hybridSearch` terminal: in-memory returns an empty result (no ts_rank +
 *  vector distance fusion). */
function executeHybridSearchTerminal(
  q: QueryJson,
  hs: NonNullable<QueryJson["hybridSearch"]>,
  tableDef: TableJson,
  eq: unknown[],
  hasRange: boolean,
): unknown {
  if (
    q.index !== undefined ||
    eq.length > 0 ||
    hasRange ||
    q.order !== undefined ||
    q.unique ||
    q.first ||
    q.count ||
    q.distinct ||
    q.aggregate !== undefined ||
    q.filter !== undefined ||
    q.search !== undefined ||
    q.vectorSearch !== undefined ||
    q.take !== undefined
  ) {
    throw new RtDbError("BAD_REQUEST", "hybridSearch cannot be combined with any other terminal");
  }
  validateQueryText("hybridSearch", hs.query);
  const vectorIndex =
    hs.vectorIndex !== undefined && hs.vectorIndex !== null
      ? requireVectorIndex(tableDef, hs.vectorIndex)
      : tableDef.indexes?.find((i) => i.vector);
  if (!vectorIndex) {
    throw new RtDbError(
      "BAD_REQUEST",
      "hybrid search requires both a search index and a vector index on the table",
    );
  }
  requireDimensions("hybridSearch", hs.vector, vectorIndex, "vector index");
  if (hs.limit > MAX_TAKE) {
    throw new RtDbError("BAD_REQUEST", `hybridSearch limit exceeds maximum of ${MAX_TAKE}`);
  }
  // No in-memory hybrid ranking; return an empty result rather than silently
  // misranking by falling through to the collect path.
  if (q.paginate !== undefined) {
    // ENH-030: `paginate` composes, but there is nothing to page — the harness
    // fuses no ts_rank with any vector distance, so every hybrid result is
    // empty. An empty page is therefore always the LAST page, and mints no
    // `nextCursor`. (Deliberately not the empty array the unpaginated arm
    // returns: `paginate` still changes the result ENVELOPE.)
    return { docs: [] } satisfies PaginatedResultJson;
  }
  return [];
}

/** `search` terminal: full-text matching under websearch syntax (default
 *  `tsquery` mode — quoted phrases, `or`, `-term`; FM-31) or
 *  case-insensitive substring matching (`trgm` mode), each with a
 *  deterministic relevance stand-in. QA-002 decomposition: `planSearch`
 *  applies every BAD_REQUEST gate once, each mode scores in its own helper,
 *  and this function keeps the mode branch plus the shared rank/paginate
 *  tail — the same shape go-client mirrors (`planSearch` + per-mode runners).
 *  `take` (already capped to MAX_TAKE above) limits the unpaginated result. */
function executeSearchTerminal(
  q: QueryJson,
  tableDef: TableJson,
  eq: unknown[],
  hasRange: boolean,
  rowsFor: (table: string) => Map<string, StoredRow>,
): unknown {
  if (
    q.index !== undefined ||
    eq.length > 0 ||
    hasRange ||
    q.order !== undefined ||
    q.unique ||
    q.first ||
    q.count ||
    q.distinct ||
    q.aggregate !== undefined ||
    q.filter !== undefined ||
    q.vectorSearch !== undefined ||
    q.hybridSearch !== undefined
  ) {
    throw new RtDbError(
      "BAD_REQUEST",
      "search cannot be combined with index, eq, range bounds, order, unique, first, count, distinct, aggregate, filter, or vector search",
    );
  }
  const plan = planSearch(q, tableDef);
  const rows = rowsFor(q.table);
  const scored =
    plan.search.mode === "trgm"
      ? scoreTrgmSearch(plan, tableDef, rows)
      : scoreTsquerySearch(plan, tableDef, rows);
  scored.sort((a, b) =>
    a.score !== b.score ? b.score - a.score : compareTiebreakDesc(a.row, b.row),
  );
  if (q.paginate !== undefined) {
    // ENH-030: page the SAME ranked order the unpaginated arm returns — score
    // desc, then `created_at` desc, then `id` desc — so the concatenation of
    // the pages is exactly the full ranked result. `take` is forbidden
    // alongside `paginate`, so the whole scored set is the pool, mirroring the
    // server's paginated form (whose `LIMIT` is `numItems + 1` with no pool
    // cap). `_searchSnippet` still rides along on each page when opted in.
    return paginateResult(q.paginate, scored, {
      sortKeys: SEARCH_SORT_KEYS,
      sortPgs: SEARCH_SORT_PGS,
      dir: "desc",
      sortValueOf: searchHitSortValue,
      toDoc: searchHitDoc,
      validateCursor: validateSearchCursorValues,
    });
  }
  return scored.slice(0, q.take ?? MAX_TAKE).map(searchHitDoc);
}

/** The validated `search` plan: the spec, its resolved search index, and the
 *  mode-shaped options — every BAD_REQUEST gate (empty query, the SEC-007
 *  byte cap, index resolution, the trgm/snippet/rankMode/minSimilarity mode
 *  combinations, and the composed filter's field validation) applied once up
 *  front so the scoring arms work on a well-formed spec. Mirrors go-client's
 *  `searchPlan`/`planSearch`. */
interface SearchPlan {
  search: SearchQuery;
  searchDef: IndexJson;
  snippet: boolean;
  minSimilarity: number | undefined;
}

/** Validates the `search` spec against the table and resolves its index. */
function planSearch(q: QueryJson, tableDef: TableJson): SearchPlan {
  // biome-ignore lint/style/noNonNullAssertion: dispatcher only calls this under q.search !== undefined
  const search = q.search!;
  validateQueryText("search", search.query);
  const searchDef = tableDef.indexes?.find((i) => i.name === search.index && i.search);
  if (!searchDef) {
    throw new RtDbError("BAD_REQUEST", `search index '${search.index}' not found`);
  }
  // FM-30: mirrors server `compile_search` — `trgm` mode requires the index
  // to have declared (or been grandfathered) `trgm: true`.
  if (search.mode === "trgm" && !searchDef.trgm) {
    throw new RtDbError(
      "BAD_REQUEST",
      `search index '${search.index}' does not declare trgm: true — trgm mode requires it`,
    );
  }
  // Validate the search-level filter against declared fields once (mirrors
  // server `compile_filter` composed into the search WHERE).
  if (search.filter) {
    validateFilter(search.filter, tableDef);
  }
  // `snippet` needs a tsquery tree to highlight; trgm mode matches raw
  // substrings, so the combination is rejected rather than silently
  // ignored (mirrors server compile_search).
  const snippet = search.snippet === true;
  if (snippet && search.mode === "trgm") {
    throw new RtDbError("BAD_REQUEST", "snippet is only supported in tsquery mode");
  }
  if (search.rankMode !== undefined && search.mode === "trgm") {
    throw new RtDbError("BAD_REQUEST", "rankMode is only supported in tsquery mode");
  }
  const minSimilarity = search.minSimilarity;
  if (minSimilarity !== undefined) {
    if (search.mode !== "trgm") {
      throw new RtDbError("BAD_REQUEST", "minSimilarity is only supported in trgm mode");
    }
    if (!(minSimilarity >= 0 && minSimilarity <= 1)) {
      throw new RtDbError("BAD_REQUEST", "minSimilarity must be between 0 and 1");
    }
  }
  return { search, searchDef, snippet, minSimilarity };
}

/** `trgm` scoring (ILIKE '%q%' + similarity() on the server): a doc matches
 *  when ANY indexed field's lowercased text contains the lowercased query as
 *  a substring — infix/prefix hits token-AND cannot make. Similarity ranking
 *  stand-in, pinned for cross-client harness parity: per doc, over the
 *  indexed fields that contain the query, score = query.length / field.length
 *  (a shorter containing field is more similar), max across fields. Same
 *  `created_at`/`id` tie-breaks as the tsquery path. */
function scoreTrgmSearch(
  plan: SearchPlan,
  tableDef: TableJson,
  rows: Map<string, StoredRow>,
): SearchHit[] {
  const { search, searchDef, minSimilarity } = plan;
  const needle = search.query.toLowerCase();
  const scored: SearchHit[] = [];
  for (const row of rows.values()) {
    if (row.deletedAt !== undefined) continue; // FM-33: stamped rows are invisible
    if (search.filter && !evalFilterExpr(search.filter, row.doc, tableDef.fields)) {
      continue;
    }
    let best = 0;
    for (const field of searchDef.fields) {
      const text = ftsStringify(row.doc[field]).toLowerCase();
      if (text.includes(needle)) {
        const similarity = needle.length / text.length;
        if (similarity > best) best = similarity;
      }
    }
    if (best > 0 && (minSimilarity === undefined || best >= minSimilarity)) {
      scored.push({ row, score: best });
    }
  }
  return scored;
}

/** `tsquery` (default) scoring: the websearch approximation — mirror
 *  `websearch_to_tsquery` semantics closely enough that a unit test can
 *  assert match/no-match: quoted phrases require adjacency, bare `or` unions
 *  alternatives, `-term` excludes, plain terms stay AND (a pure superset of
 *  the former plainto token-AND for plain input). A doc matches when ANY
 *  alternative matches against the concatenated text of the search index's
 *  declared fields. Ranking is a deterministic stand-in (query-lexeme
 *  frequency desc, then `created_at` desc, then `id` desc) — exact `ts_rank`
 *  order is intentionally not replicated. */
function scoreTsquerySearch(
  plan: SearchPlan,
  tableDef: TableJson,
  rows: Map<string, StoredRow>,
): SearchHit[] {
  const { search, searchDef, snippet } = plan;
  const alts = parseWebsearchQuery(search.query);
  // Every positive lexeme across the alternatives (the query tree ts_headline
  // would mark on the server) — reused for scoring and snippet highlights.
  const positives = new Set(alts.flatMap((a) => [...a.terms, ...a.phrases.flat()]));
  const scored: SearchHit[] = [];
  for (const row of rows.values()) {
    if (row.deletedAt !== undefined) continue; // FM-33: stamped rows are invisible
    if (search.filter && !evalFilterExpr(search.filter, row.doc, tableDef.fields)) {
      continue;
    }
    const source = searchDef.fields.map((f) => ftsStringify(row.doc[f])).join(" ");
    const docTokens = ftsTokens(source);
    if (!alts.some((a) => altMatches(a, docTokens))) {
      continue;
    }
    let score = 0;
    for (const dt of docTokens) {
      if (positives.has(dt)) score++;
    }
    const hit: SearchHit = { row, score };
    if (snippet) hit.snippet = buildSearchSnippet(source, positives);
    scored.push(hit);
  }
  return scored;
}

/** `count` terminal: COUNT(*) over the matching set. */
function executeCountTerminal(filtered: StoredRow[]): number {
  return filtered.length;
}

/** `distinct` terminal: unique values of the index field after the eq prefix
 *  over the matching set. An int64 field projects through the decimal-string
 *  wire convention (RT-014): values emit as decimal strings, ordered and
 *  capped as numbers. */
function executeDistinctTerminal(
  tableDef: TableJson,
  indexDef: IndexJson | null,
  eqLen: number,
  filtered: StoredRow[],
): unknown {
  if (!indexDef) {
    throw new RtDbError("BAD_REQUEST", "distinct requires an index field beyond the eq prefix");
  }
  if (eqLen >= indexDef.fields.length) {
    throw new RtDbError("BAD_REQUEST", "distinct requires an index field beyond the eq prefix");
  }
  const field = indexDef.fields[eqLen];
  const fieldPg = indexColumnType(tableDef.fields[field]).pg;
  const isInt64Field = fieldPg === "int64";
  const seen = new Set<unknown>();
  const values: unknown[] = [];
  for (const row of filtered) {
    // An absent optional field is SQL NULL in the typed column; DISTINCT
    // keeps one NULL row (corpus `distinct-includes-null`; the server's
    // NULLS-last asc ordering puts it after every string). A null key is
    // distinct from the string "null" in the Set, so the two cannot collapse.
    const raw = row.doc[field];
    const v = raw === undefined ? null : raw;
    // RT-014: an int64 field projects through the same decimal-string wire
    // convention as aggregate sum/min/max (`to_jsonb(col)::text`) — every
    // distinct value emits as its exact decimal string (a raw JSON number
    // loses precision past 2^53), and equal values stored in mixed
    // string/number forms collapse onto one row like the server's DISTINCT.
    const out = isInt64Field && v !== null ? (typeof v === "string" ? v : String(v)) : v;
    const key =
      out === null
        ? null
        : typeof out === "number" || typeof out === "string" || typeof out === "boolean"
          ? out
          : JSON.stringify(out);
    if (!seen.has(key)) {
      seen.add(key);
      values.push(out);
    }
  }
  values.sort((a, b) => compareIndexValues(a, b, fieldPg));
  return values.slice(0, MAX_TAKE);
}

/** `aggregate` terminal: supports legacy single-op results and wire-v2
 * multi-op/composite-group results. */
/** Shared validation + planning output for `executeAggregateTerminal`: the
 * op/alias list, the resolved groupBy fields, and the aggregate field (null
 * when every op is count — counts consume no field). */
interface AggregatePlan {
  ops: Array<[string, AggregateOp]>;
  groupFields: string[];
  legacy: boolean;
  aggregateField: string | null;
}

/** Validates an AggregateSpec against the scan plan and resolves the ops
 * list, groupBy fields, and aggregate field — all the BAD_REQUEST gates
 * (mutual exclusion, alias charset, groupBy membership, numeric-field
 * requirements) in one place so the shaping arms can assume a well-formed
 * plan. Mirrors go-client's `planAggregate`. */
function planAggregate(
  q: QueryJson,
  tableDef: TableJson,
  indexDef: IndexJson | null,
  eqLen: number,
): AggregatePlan {
  const isNumeric = (fieldName: string): boolean => {
    const ft = tableDef.fields[fieldName];
    // `number` and `int64` are the numeric indexable types; an optional
    // wrapper unwraps to its inner type. Mirrors server `is_numeric_index_field`.
    if (!ft) return false;
    const tag = (ft as { type: string }).type;
    if (tag === "number" || tag === "int64") return true;
    if (tag === "optional") {
      const inner = (ft as { inner: { type: string } }).inner;
      return inner?.type === "number" || inner?.type === "int64";
    }
    return false;
  };
  // biome-ignore lint/style/noNonNullAssertion: dispatcher only calls this under q.aggregate !== undefined
  const { op, aggregates, groupBy = false } = q.aggregate!;
  if (op !== undefined && aggregates !== undefined) {
    throw new RtDbError("BAD_REQUEST", "aggregate op and aggregates are mutually exclusive");
  }
  const ops: Array<[string, AggregateOp]> = aggregates
    ? Object.entries(aggregates)
    : op
      ? [[op, op]]
      : [];
  if (ops.length === 0) {
    throw new RtDbError("BAD_REQUEST", "aggregate requires op or aggregates");
  }
  for (const [alias] of ops) {
    if (!/^[A-Za-z0-9_]{1,64}$/.test(alias)) {
      throw new RtDbError("BAD_REQUEST", "aggregates alias may contain only [A-Za-z0-9_]");
    }
  }
  const needsField = ops.some(([, aggregateOp]) => aggregateOp !== "count");
  // `count` aggregates rows, not a field — it consumes no aggregate index
  const legacy = op !== undefined && aggregates === undefined && !Array.isArray(groupBy);
  if (Array.isArray(groupBy) && groupBy.length === 0) {
    throw new RtDbError("BAD_REQUEST", "aggregate groupBy list must not be empty");
  }
  const groupFields =
    groupBy === true ? [indexDef?.fields[eqLen]] : Array.isArray(groupBy) ? groupBy : [];
  if (groupFields.some((field) => field === undefined)) {
    throw new RtDbError(
      "BAD_REQUEST",
      "aggregate groupBy requires an index field beyond the eq prefix",
    );
  }
  const resolvedGroups: string[] = [];
  for (const field of groupFields) {
    if (field === undefined) {
      throw new RtDbError(
        "BAD_REQUEST",
        "aggregate groupBy requires an index field beyond the eq prefix",
      );
    }
    resolvedGroups.push(field);
  }
  if (
    resolvedGroups.length > 0 &&
    (!indexDef || resolvedGroups.some((field) => !indexDef.fields.includes(field)))
  ) {
    throw new RtDbError("BAD_REQUEST", "aggregate groupBy field is not a declared index field");
  }
  const repeated = resolvedGroups.find((field, i) => resolvedGroups.indexOf(field) !== i);
  if (repeated !== undefined) {
    throw new RtDbError(
      "BAD_REQUEST",
      `aggregate groupBy field '${repeated}' is listed more than once`,
    );
  }
  let aggregateField: string | null = null;
  if (needsField) {
    if (!indexDef)
      throw new RtDbError("BAD_REQUEST", "aggregate requires an index field beyond the eq prefix");
    const found = indexDef.fields.slice(eqLen).find((field) => !resolvedGroups.includes(field));
    if (!found)
      throw new RtDbError("BAD_REQUEST", "aggregate requires an index field beyond the eq prefix");
    aggregateField = found;
    for (const [, aggregateOp] of ops) {
      if ((aggregateOp === "sum" || aggregateOp === "avg") && !isNumeric(aggregateField)) {
        throw new RtDbError(
          "BAD_REQUEST",
          `aggregate op ${aggregateOp} requires a numeric index field`,
        );
      }
    }
    if (groupBy === true && eqLen + 1 >= indexDef.fields.length) {
      throw new RtDbError(
        "BAD_REQUEST",
        "aggregate groupBy requires two index fields beyond the eq prefix",
      );
    }
  }
  validateHaving(q.aggregate?.having, ops, resolvedGroups.length > 0, aggregateField, isNumeric);
  return { ops, groupFields: resolvedGroups, legacy, aggregateField };
}

const HAVING_BOUNDS = ["eq", "ne", "gt", "gte", "lt", "lte"] as const;

/** BAD_REQUEST gates for `having`, mirroring the server's `build_having`. */
function validateHaving(
  having: Record<string, AggregateHavingCmp> | undefined,
  ops: Array<[string, AggregateOp]>,
  grouped: boolean,
  aggregateField: string | null,
  isNumeric: (field: string) => boolean,
): void {
  if (having === undefined) return;
  if (!grouped) throw new RtDbError("BAD_REQUEST", "aggregate having requires groupBy");
  const entries = Object.entries(having);
  if (entries.length === 0) {
    throw new RtDbError("BAD_REQUEST", "aggregate having must not be empty");
  }
  for (const [name, cmp] of entries) {
    const found = ops.find(([alias]) => alias === name);
    if (!found) {
      throw new RtDbError("BAD_REQUEST", `aggregate having references unknown aggregate '${name}'`);
    }
    if (!HAVING_BOUNDS.some((bound) => cmp[bound] != null)) {
      throw new RtDbError("BAD_REQUEST", `aggregate having '${name}' needs at least one bound`);
    }
    if (found[1] !== "count" && (aggregateField === null || !isNumeric(aggregateField))) {
      throw new RtDbError("BAD_REQUEST", `aggregate having '${name}' requires a numeric aggregate`);
    }
  }
}

/** True when `cell` (a number, or an int64 decimal string) satisfies every
 *  bound of every `having` entry. A null aggregate fails, like SQL. */
function havingKeeps(
  having: Record<string, AggregateHavingCmp>,
  cellOf: (name: string) => unknown,
): boolean {
  return Object.entries(having).every(([name, cmp]) => {
    const cell = cellOf(name);
    if (typeof cell !== "number" && typeof cell !== "string") return false;
    const n = Number(cell);
    if (Number.isNaN(n)) return false;
    return (
      (cmp.eq == null || n === cmp.eq) &&
      (cmp.ne == null || n !== cmp.ne) &&
      (cmp.gt == null || n > cmp.gt) &&
      (cmp.gte == null || n >= cmp.gte) &&
      (cmp.lt == null || n < cmp.lt) &&
      (cmp.lte == null || n <= cmp.lte)
    );
  });
}

/** Caps grouped rows at MAX_TAKE (AFTER `having`); a capped result is
 *  `{groups, truncated: true}`, an under-cap one stays the bare array. */
function capGroups<T>(rows: T[]): T[] | AggregateGroupsTruncated<T> {
  return rows.length > MAX_TAKE ? { groups: rows.slice(0, MAX_TAKE), truncated: true } : rows;
}

function executeAggregateTerminal(
  q: QueryJson,
  tableDef: TableJson,
  indexDef: IndexJson | null,
  eqLen: number,
  filtered: StoredRow[],
): unknown {
  const plan = planAggregate(q, tableDef, indexDef, eqLen);
  const aggregateField = plan.aggregateField;
  const valueFor = (row: StoredRow, aggregateOp: AggregateOp): unknown[] => {
    if (aggregateOp === "count" || aggregateField === null) return [row];
    return [row.doc[aggregateField]];
  };
  const evaluate = (rows: StoredRow[], aggregateOp: AggregateOp): unknown => {
    const values = rows
      .flatMap((row) => valueFor(row, aggregateOp))
      .filter((value) => value !== null && value !== undefined);
    if (aggregateOp === "count") return rows.length;
    if (values.length === 0 || aggregateField === null) return null;
    return applyAggregate(aggregateOp, values, indexColumnType(tableDef.fields[aggregateField]).pg);
  };
  if (plan.groupFields.length > 0) {
    return aggregateGrouped(plan, tableDef, filtered, evaluate, q.aggregate?.having);
  }
  return aggregateScalar(plan, filtered, evaluate);
}

/** Shapes the grouped result: one row per group sorted by key ascending
 * (legacy boolean groupBy emits `{key, value}`; wire-v2 emits `{keys,
 * values}`), capped by MAX_TAKE after `having`. */
function aggregateGrouped(
  plan: AggregatePlan,
  tableDef: TableJson,
  filtered: StoredRow[],
  evaluate: (rows: StoredRow[], op: AggregateOp) => unknown,
  having: Record<string, AggregateHavingCmp> | undefined,
): unknown {
  const sorted = groupRows(plan.groupFields, tableDef, filtered);
  if (plan.legacy) {
    const legacyOp = plan.ops[0]?.[1];
    if (legacyOp === undefined) {
      throw new RtDbError("BAD_REQUEST", "aggregate requires op or aggregates");
    }
    return capGroups(
      sorted
        .map(({ keys, rows }) => ({ key: keys[0], value: evaluate(rows, legacyOp) }))
        .filter((row) => having === undefined || havingKeeps(having, () => row.value)),
    );
  }
  return capGroups(
    sorted
      .map(({ keys, rows }) => ({
        keys,
        values: Object.fromEntries(
          plan.ops.map(([alias, aggregateOp]) => [alias, evaluate(rows, aggregateOp)]),
        ),
      }))
      .filter((row) => having === undefined || havingKeeps(having, (name) => row.values[name])),
  );
}

/** Groups `filtered` rows by the resolved groupBy fields (rows missing a
 * field form the SQL NULL group), sorts groups by key ascending per
 * `compareIndexValues`. The MAX_TAKE cap is applied by the caller. */
function groupRows(
  groupFields: string[],
  tableDef: TableJson,
  filtered: StoredRow[],
): Array<{ keys: unknown[]; rows: StoredRow[] }> {
  const groups = new Map<string, { keys: unknown[]; rows: StoredRow[] }>();
  for (const row of filtered) {
    const keys = groupFields.map((field) => row.doc[field] ?? null);
    const key = JSON.stringify(keys);
    const existing = groups.get(key);
    if (existing) existing.rows.push(row);
    else groups.set(key, { keys, rows: [row] });
  }
  return [...groups.values()].sort((a, b) => {
    for (let i = 0; i < groupFields.length; i++) {
      const pg = indexColumnType(tableDef.fields[groupFields[i]]).pg;
      const cmp = compareIndexValues(a.keys[i], b.keys[i], pg);
      if (cmp !== 0) return cmp;
    }
    return 0;
  });
}

/** Shapes the ungrouped result: the bare evaluated value (legacy) or one
 * `{alias: value}` entry per op (wire-v2). */
function aggregateScalar(
  plan: AggregatePlan,
  filtered: StoredRow[],
  evaluate: (rows: StoredRow[], op: AggregateOp) => unknown,
): unknown {
  if (plan.legacy) {
    const legacyOp = plan.ops[0]?.[1];
    if (legacyOp === undefined) {
      throw new RtDbError("BAD_REQUEST", "aggregate requires op or aggregates");
    }
    return evaluate(filtered, legacyOp);
  }
  return Object.fromEntries(
    plan.ops.map(([alias, aggregateOp]) => [alias, evaluate(filtered, aggregateOp)]),
  );
}

/** `paginate` terminal: keyset-cursor paging over the already-filtered,
 * already-sorted set. The sort columns mirror the producing sort (unbound
 * index fields after the eq prefix, then `__createdAt`, then `__id`); the
 * cursor encodes one value per column. */
function executePaginateTerminal(
  paginate: Paginate,
  tableDef: TableJson,
  filtered: StoredRow[],
  plan: ScanPlan,
  dir: Order,
): PaginatedResultJson {
  const { sortKeys, sortPgs } = sortKeysFor(tableDef, plan.indexDef, plan.typedEq.length);
  return paginateResult(paginate, filtered, {
    sortKeys,
    sortPgs,
    dir,
    sortValueOf: sortValue,
    toDoc: mergeDoc,
    validateCursor: (values) => validateCursorValues(values, sortKeys, tableDef),
  });
}

// ====== ENH-030: cursor pagination over the ranked terminals ======
//
// `search`/`vectorSearch`/`hybridSearch` each rank rows by a scalar key, and
// `paginate` composes with all three as a PEER clause exactly the way `take`
// already composes with `search`: it does not change which terminal runs, only
// the row cap, the keyset resume predicate, and the result envelope. The server
// pages over `[<ranking key>, created_at, id]`, all `DESC` bar `vectorSearch`'s
// ascending distance. This harness models `search`'s relevance ranking (a
// query-lexeme-frequency stand-in) but not vector distance, so its sort columns
// are `[__score, __createdAt, __id]` for `search` and `[__createdAt, __id]` for
// `vectorSearch` — every column `desc`, so no per-column direction is needed.
// Cursors are minted and consumed by this engine alone, so their bytes need not
// match the server's; only the round-trip must hold.

/** One scored `search` hit: the row, its relevance stand-in, and the snippet
 *  when `snippet: true` was requested. `score` is REQUIRED — an absent score
 *  would compare as `null` and sort last, silently corrupting the one column
 *  that carries the ranking. */
interface SearchHit {
  row: StoredRow;
  score: number;
  snippet?: string;
}

/** `search`'s keyset sort columns: the relevance stand-in, then the same
 *  `created_at`/`id` tie-breakers the unpaginated ranking already applies. */
const SEARCH_SORT_KEYS: string[] = ["__score", "__createdAt", "__id"];
const SEARCH_SORT_PGS: PgType[] = ["number", "number", "text"];

/** `vectorSearch`'s keyset sort columns. The distance column the server pages
 *  on has no counterpart here (no pgvector in the harness), leaving the two
 *  tie-breakers as the total order. */
const RANKED_TIEBREAK_KEYS: string[] = ["__createdAt", "__id"];
const RANKED_TIEBREAK_PGS: PgType[] = ["number", "text"];

/** Renders one scored `search` hit as its wire doc, carrying `_searchSnippet`
 *  when the query opted in (server `execute_ranked_paginated`'s snippet arm). */
function searchHitDoc(hit: SearchHit): Record<string, unknown> {
  return hit.snippet !== undefined
    ? { ...mergeDoc(hit.row), _searchSnippet: hit.snippet }
    : mergeDoc(hit.row);
}

/** Sort-column reader for a scored `search` hit: the synthetic `__score`
 *  column, else the shared `StoredRow` accessor. */
function searchHitSortValue(hit: SearchHit, key: string): unknown {
  return key === "__score" ? hit.score : sortValue(hit.row, key);
}

/** Type-checks a ranked terminal's cursor values positionally — the ranking
 *  key, then `created_at`, then `id` (server `SortCol::Rank`/`CreatedAt`/`Id`
 *  cursor binds). The column count is checked by `paginateResult` first. */
function validateSearchCursorValues(values: unknown[]): void {
  if (typeof values[0] !== "number") {
    throw new RtDbError("BAD_REQUEST", "cursor value for the ranking key must be a number");
  }
  validateTiebreakCursorValues(values.slice(1));
}

/** Type-checks the `created_at`/`id` tie-breaker cursor values a ranked
 *  terminal's cursor always ends with. */
function validateTiebreakCursorValues(values: unknown[]): void {
  if (typeof values[0] !== "number") {
    throw new RtDbError("BAD_REQUEST", "cursor value for created_at must be a number");
  }
  if (typeof values[1] !== "string") {
    throw new RtDbError("BAD_REQUEST", "cursor value for id must be a string");
  }
}

/** Orders two rows by the `created_at` DESC, `id` DESC tie-breakers every
 *  ranked terminal shares. */
function compareTiebreakDesc(a: StoredRow, b: StoredRow): number {
  if (a.createdAt !== b.createdAt) {
    return b.createdAt - a.createdAt;
  }
  return a.id > b.id ? -1 : a.id < b.id ? 1 : 0;
}

/** Collect terminal: the post-sort tail covering `unique` (at-most-one
 *  match), `first` (head), and the default `take`-limited collect. Mirrors the
 *  server's `execute_collect_terminal`. */
function executeCollectTerminal(q: QueryJson, filtered: StoredRow[]): unknown {
  if (q.unique) {
    if (filtered.length > 1) {
      throw new RtDbError("PRECONDITION_FAILED", "unique query matched multiple documents");
    }
    return filtered[0] ? mergeDoc(filtered[0]) : null;
  }
  if (q.first) {
    return filtered[0] ? mergeDoc(filtered[0]) : null;
  }
  const limit = q.take ?? MAX_TAKE;
  return filtered.slice(0, limit).map((row) => mergeDoc(row));
}

/** How a keyset page reads, type-checks and renders rows of one particular
 *  shape. `paginateResult` is generic over the row type so the btree `paginate`
 *  terminal (bare `StoredRow`s sorted over index fields) and the ranked
 *  terminals (ENH-030: scored hits sorted over a ranking key) share ONE cursor
 *  implementation instead of growing a second one. */
interface KeysetSpec<R> {
  /** Sort columns, outermost first; the cursor carries one value per column. */
  sortKeys: string[];
  /** Storage type of each sort column, for the int64-aware comparator. */
  sortPgs: PgType[];
  /** Sort direction, shared by every column. The ranked terminals sort every
   *  column `desc`; the btree terminal uses the query's own `order`. */
  dir: Order;
  /** Reads one sort column's value off one row. */
  sortValueOf: (row: R, key: string) => unknown;
  /** Renders a page row as its wire doc. */
  toDoc: (row: R) => unknown;
  /** Positional type check of the decoded cursor values (a port of server
   *  `SortCol::cursor_bind`); runs after the column-count check. */
  validateCursor: (values: unknown[]) => void;
}

/** Cursor keyset pagination — a port of server `query.rs`'s paginate branch.
 *  `sorted` is already filtered and sorted over `spec.sortKeys` in direction
 *  `spec.dir`. The cursor stores one value per sort column; the resume
 *  predicate is the standard OR-of-AND row-value comparison, so paging is
 *  stable (the unique `id` tiebreaker means no row is skipped or duplicated
 *  across pages). `spec.sortPgs[i]` is the storage type of `spec.sortKeys[i]`
 *  so the resume predicate uses the same int64-aware comparator as the
 *  producing sort. */
function paginateResult<R>(
  paginate: Paginate,
  sorted: R[],
  spec: KeysetSpec<R>,
): PaginatedResultJson {
  const { numItems: requested, cursor } = paginate;
  const numItems = Math.min(requested, MAX_TAKE);

  let rows = sorted;
  if (cursor) {
    const cursorValues = decodePaginateCursor(cursor);
    if (cursorValues.length !== spec.sortKeys.length) {
      throw new RtDbError(
        "BAD_REQUEST",
        `cursor has ${cursorValues.length} value(s) but this query sorts over ${spec.sortKeys.length} column(s)`,
      );
    }
    spec.validateCursor(cursorValues);
    rows = sorted.filter((row) => isAfterCursor(row, cursorValues, spec));
  }

  // Fetch one past the page size so a next page is detectable without a second
  // pass; the extra is discarded after the has-next check (server `LIMIT n+1`).
  const fetched = rows.slice(0, numItems + 1);
  const hasNext = fetched.length > numItems;
  if (hasNext) {
    fetched.pop();
  }
  const docs = fetched.map((row) => spec.toDoc(row));
  // The next cursor is built from the page's last row; absent when the page is
  // empty or this was the final page. ARC-133:PaginatedResultJson.nextCursor
  // is `?:`-optional, so the key is included only when a cursor exists
  // (exactOptionalPropertyTypes forbids assigning literal `undefined`).
  const nextCursor =
    hasNext && fetched.length > 0
      ? encodeCursor(spec.sortKeys.map((key) => spec.sortValueOf(fetched[fetched.length - 1], key)))
      : undefined;
  return { docs, ...(nextCursor === undefined ? {} : { nextCursor }) };
}

/** Decodes a paginate cursor, rethrowing the live client's generic parse error
 *  as a server-shaped `BAD_REQUEST` (server `decode_cursor` → bad_request). */
function decodePaginateCursor(cursor: string): unknown[] {
  let values: unknown;
  try {
    values = decodeCursor(cursor);
  } catch (e) {
    throw new RtDbError("BAD_REQUEST", `invalid cursor: ${(e as Error).message}`);
  }
  if (!Array.isArray(values)) {
    throw new RtDbError("BAD_REQUEST", "invalid cursor: expected an array");
  }
  return values;
}

/** Type-checks decoded cursor values positionally against the sort columns —
 *  a port of server `SortCol::cursor_bind` (index fields via `eq_bind_for`,
 *  `created_at` as number, `id` as string). The final two columns are always
 *  `__createdAt` / `__id`; the rest are unbound indexed fields. */
function validateCursorValues(
  cursorValues: unknown[],
  sortKeys: string[],
  tableDef: TableJson,
): void {
  for (let i = 0; i < sortKeys.length - 2; i++) {
    const value = cursorValues[i];
    // Null sorts (nulls-last) and is a legitimate value for an optional index
    // field; only type-check present values, mirroring the server's typed bind.
    if (value !== null) {
      // Cursor components stay in the server's minted (stored) wire form: an
      // int64 field's cursor value is a decimal STRING — the server's cursor
      // decode rejects JSON numbers there even though its eq/filter paths
      // now accept them (RT-002 loosened eq, not cursors).
      const fieldTy = tableDef.fields[sortKeys[i]];
      const inner = fieldTy?.type === "optional" ? fieldTy.inner : fieldTy;
      if (inner?.type === "int64") {
        if (!isInt64String(value)) {
          throw new RtDbError("BAD_REQUEST", "cursor value must be an int64 string");
        }
      } else {
        coerceIndexValue(tableDef, sortKeys[i], value);
      }
    }
  }
  const createdAt = cursorValues[sortKeys.length - 2];
  if (typeof createdAt !== "number") {
    throw new RtDbError("BAD_REQUEST", "cursor value for created_at must be a number");
  }
  const id = cursorValues[sortKeys.length - 1];
  if (typeof id !== "string") {
    throw new RtDbError("BAD_REQUEST", "cursor value for id must be a string");
  }
}

/** The keyset resume predicate: true when `row` sorts strictly after the cursor
 *  row. This is the lexicographic "greater than" expanded to OR-of-AND —
 *
 *    (c0 OP v0) OR (c0 = v0 AND c1 OP v1) OR ... —
 *
 *  where OP is `>` (asc) / `<` (desc). Evaluated with the same `null`-sorts-last
 *  comparator as the sort, so it agrees with the ordering that produced `sorted`. */
function isAfterCursor<R>(row: R, cursorValues: unknown[], spec: KeysetSpec<R>): boolean {
  const { sortKeys, sortPgs, dir, sortValueOf } = spec;
  for (let i = 0; i < sortKeys.length; i++) {
    let prefixEqual = true;
    for (let j = 0; j < i; j++) {
      if (compareIndexValues(sortValueOf(row, sortKeys[j]), cursorValues[j], sortPgs[j]) !== 0) {
        prefixEqual = false;
        break;
      }
    }
    if (!prefixEqual) {
      continue;
    }
    const cmp = compareIndexValues(sortValueOf(row, sortKeys[i]), cursorValues[i], sortPgs[i]);
    if (dir === "desc" ? cmp < 0 : cmp > 0) {
      return true;
    }
  }
  return false;
}

/** Sort value for a synthetic sort key, normalizing an absent optional index
 *  field to `null` so cursor encoding and the resume predicate stay consistent
 *  with the `null`-sorts-last comparator. */
function sortValue(row: StoredRow, key: string): unknown {
  if (key === "__createdAt") {
    return row.createdAt;
  }
  if (key === "__id") {
    return row.id;
  }
  const v = row.doc[key];
  return v === undefined ? null : v;
}
