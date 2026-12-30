//! Query engine (`run_query`) + index/cursor/aggregate helpers.
//!
//! Extracted from `in_memory.rs` (QA-108). Pure file movement - behavior
//! unchanged; `run_query` keeps `pub` visibility via a second
//! `impl InMemoryRtDbClient` block. `collect_index_key` and `require_index`
//! widen from private to `pub(super)` so the store (in `mod.rs`) can call them.

use super::*;

mod aggregate;
mod index_encoding;
mod pagination;
mod projection;
mod search;
pub(in crate::in_memory) use index_encoding::collect_index_key;
pub use index_encoding::{
    IndexedType, PgType, apply_aggregate, coerce_index_value, compare_index_values,
    index_column_type, merge_doc, type_tag,
};
use pagination::{
    RankedRow, execute_paginate_terminal, paginate_ranked, rank_value, sort_ranked_rows,
};
pub(in crate::in_memory) use projection::diff_canonical;
use projection::{expand_lookups, project_result, validate_lookups, validate_projection};
use search::{
    attach_search_snippets, parse_websearch_query, positive_lexemes, search_field_texts,
    search_operand_matches, tsquery_score,
};

impl InMemoryRtDbClient {
    /// One-shot query — ports `executeQuery` (`ts-client/src/in_memory.ts:889-1151`).
    /// Returns the terminal result as a [`Value`]:
    /// - `get(id)` / `first` → merged doc, or [`Value::Null`] when absent.
    /// - `unique` → merged doc, or `PRECONDITION_FAILED` when more than one row
    ///   matches (and [`Value::Null`] when zero match).
    /// - `count` → number of matching rows.
    /// - `take` / `collect` → array of merged docs.
    /// - `search` → websearch-operator matched docs narrowed by an optional
    ///   `filter` (no in-memory ts_rank; result order is unspecified,
    ///   compared as a set) — quoted phrases, `or` unions, and `-term`
    ///   exclusion approximated (FM-31), optionally carrying a
    ///   `_searchSnippet` highlight per hit (`snippet: true`) — or, under
    ///   `mode: "trgm"` (FM-30), case-insensitive substring matches ranked by
    ///   approximate similarity, tie-broken and capped by `take`.
    /// - `vector_search` → all docs narrowed by an optional `filter`, capped at
    ///   `limit` (no in-memory distance model; same over-approximation as the
    ///   ts/python clients).
    ///
    /// The harness is in-process — no `{result}` wire envelope; callers either
    /// match on the [`Value`] directly or use [`run`](Self::run) for typed
    /// deserialization.
    ///
    /// `filter` is structurally validated against the table's declared fields
    /// once up front (via [`validate_filter`], mirroring the server's
    /// compile-then-execute order), then evaluated per row via
    /// [`eval_filter_expr`]. `paginate` returns the wire `Paginated<T>` shape
    /// (`{docs, nextCursor?}`) via keyset-cursor paging over the sorted set;
    /// its combination guards reject `count`/`unique`/`first`/`take`. Since
    /// ENH-030 it also composes as a peer of the three ranked terminals,
    /// paging their ranking rather than replacing it — the envelope is the
    /// same, only the sort columns differ.
    pub fn run_query(&self, q: &Query) -> Result<Value, RtDbError> {
        let table_def = self.require_table(&q.table)?.clone();
        // Lookup validation runs first (the server's compile cascade order), so
        // a bad lookup spec surfaces as NOT_FOUND/BAD_REQUEST before anything
        // executes; the returned aliases are the extra names a `fields`
        // projection may then admit.
        let lookup_aliases = validate_lookups(q, &table_def, &self.tables)?;
        // Projection validation runs before every early return so all terminals
        // (including `get`) reject unknown field names up front — the same
        // compile-time gate the server runs in `compile_query` (and `/explain`).
        if let Some(fields) = &q.fields {
            validate_projection(&table_def, fields, &lookup_aliases)?;
        }
        let mut result = self.execute_query(q, &table_def)?;
        // Lookup expansion sits between terminal execution and projection (the
        // server `execute_query` seam), so joined keys are part of the shape a
        // projection then narrows and a subscription diffs.
        if !q.lookups.is_empty() {
            expand_lookups(&mut result, q, &table_def, &self.docs, &self.tables)?;
        }
        // Apply the caller's field projection at this one seam: every
        // doc-bearing terminal's docs flow back through here (mirrors server
        // `execute_query`), so one pass covers one-shot reads and every
        // subscription re-run — whose diff then sees the projected shape.
        Ok(match q.fields {
            Some(_) => project_result(result, q),
            None => result,
        })
    }

    /// The terminal dispatch behind [`run_query`](Self::run_query): guards,
    /// standalone terminals, then the shared scan → per-terminal executors.
    /// The projection seam in `run_query` wraps this, so nothing here needs
    /// to know about `fields`.
    fn execute_query(&self, q: &Query, table_def: &TableDef) -> Result<Value, RtDbError> {
        let eq = &q.eq;
        let has_range = q.gt.is_some() || q.gte.is_some() || q.lt.is_some() || q.lte.is_some();

        // ENH-028 phase 2: one table-driven check up front, replacing this
        // file's previous per-terminal hand-written peer-rejection guards
        // (the old `check_query_combinations` ladder, plus the inline guards
        // that used to open `execute_get_terminal`/
        // `execute_vector_search_terminal`/`execute_hybrid_search_terminal`/
        // `execute_search_terminal`). See `check_query_combinations` below.
        check_query_combinations(q)?;
        if q.take.is_some_and(|t| t as usize > MAX_TAKE) {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!("take exceeds maximum of {MAX_TAKE}"),
            ));
        }

        // `get` terminal — exclusive of every other clause.
        if let Some(id) = &q.get {
            return self.execute_get_terminal(q, id, eq, has_range);
        }

        // `vectorSearch` terminal — cascade mirror of server `execute_query`.
        // In-memory replica approximation: there is no pgvector distance model
        // client-side, so every table doc is a candidate; the carried `filter`
        // (the db-side `FilterExpr` DSL) narrows the set, capped at `limit`.
        // This is the same over-approximation the ts/python clients use; result
        // order is unspecified (no ranking) so callers compare as a set. QA-103:
        // the previous stub returned `[]` unconditionally, which diverged from
        // the server (and the other clients) on every non-empty match.
        if let Some(vector) = &q.vector_search {
            return self.execute_vector_search_terminal(q, vector, table_def, eq, has_range);
        }

        // `hybridSearch` terminal — cascade mirror of server `execute_query`.
        // Standalone terminal like `vectorSearch`/`search`: rejects every other
        // peer (HYBRID_SEARCH_PEERS = all except self). In-memory replica
        // approximation: no pgvector distance + ts_rank blend client-side, so
        // every table doc is a candidate, capped at `limit`. Same
        // over-approximation the ts/python clients use; result order is
        // unspecified (no ranking) so callers compare as a set.
        if let Some(hybrid) = &q.hybrid_search {
            return self.execute_hybrid_search_terminal(q, hybrid, table_def, eq, has_range);
        }

        // `search` terminal — cascade mirror of server `execute_query`.
        // In-memory replica approximation: there is no ts_rank model
        // client-side, so the default (tsquery) mode mirrors the ts-client's
        // token-AND matching against the search index's text fields (a doc
        // matches when every whitespace token of the query appears,
        // case-insensitively, as a substring of at least one indexed field's
        // string value); the carried `filter` then narrows the candidate set.
        // Result order is unspecified (no ranking) so callers compare as a
        // set. QA-103: the previous stub returned `[]` unconditionally, which
        // diverged from the server (and the other clients) on every non-empty
        // match. `mode: "trgm"` (FM-30) instead substring-matches and ranks
        // by approximate similarity — see `execute_search_terminal`.
        if let Some(search) = &q.search {
            return self.execute_search_terminal(q, search, table_def, eq, has_range);
        }

        let plan = prepare_scan(q, table_def, eq, has_range)?;
        let mut filtered = self.fetch_filtered_rows(q, &plan, &table_def.fields);

        // `count` short-circuits before the sort (the count is the cardinality
        // of the filtered set, regardless of ordering).
        if q.count {
            return self.execute_count_terminal(&filtered);
        }

        // `distinct` terminal: unique values of the index field immediately
        // after the eq prefix over the matching set, sorted ascending, capped by
        // MAX_TAKE. Ports ts `executeQuery` :1355-1382 and the server's distinct
        // arm. Null index values are included once (a single NULL, sorted
        // last in ASC).
        if q.distinct {
            return self.execute_distinct_terminal(
                table_def,
                plan.index_def.as_ref(),
                &plan.typed_eq,
                &filtered,
            );
        }

        // `aggregate` terminal: <OP> over the index field after the eq prefix
        // (groupBy: group by that field, aggregate the next). Ports ts
        // `executeQuery` :1391-1462 and the server's aggregate arm. Null agg
        // values are skipped (SQL SUM/AVG/MIN/MAX ignore NULL); an empty scalar
        // set yields null, an empty group yields a null `value`. Group count is
        // capped by MAX_TAKE.
        if let Some(agg) = &q.aggregate {
            return self.execute_aggregate_terminal(
                agg,
                table_def,
                plan.index_def.as_ref(),
                &plan.typed_eq,
                &filtered,
            );
        }

        // Sort keys: unbound index fields (after the eq prefix), then
        // `_creationTime`, then `_id`. The unique `id` tiebreaker means the
        // order is total — no row is ambiguous relative to another.
        let dir = q.order.unwrap_or(Order::Asc);
        sort_filtered_rows(&mut filtered, table_def, &plan, dir);

        // `paginate` terminal: keyset-cursor paging over the sorted set. Ports
        // TS `executeQuery` :1135-1137 → `paginateResult` (`:1164-1202`). The
        // sort columns mirror the sort above (unbound index fields after the
        // eq prefix, then `_creationTime`, then `_id`); the cursor encodes one
        // value per column.
        if let Some(pag) = &q.paginate {
            return execute_paginate_terminal(pag, table_def, &filtered, &plan, dir);
        }

        self.execute_collect_terminal(q, filtered)
    }

    /// Row fetch + filter (eq prefix → range → filter hook) over
    /// `self.docs`, per `plan`. FM-33: a soft-deleted row is absent to every
    /// read terminal (the server composes the same live-only predicate into
    /// every scan WHERE). Mirrors the ts/python engines' `fetchFilteredRows`
    /// / `_fetch_filtered_rows`.
    fn fetch_filtered_rows(
        &self,
        q: &Query,
        plan: &ScanPlan,
        fields: &BTreeMap<String, FieldType>,
    ) -> Vec<StoredRow> {
        // Row fetch + filter (eq prefix → range → filter hook).
        let mut filtered: Vec<StoredRow> = Vec::new();
        for ((t, _id), row) in &self.docs {
            if t != &q.table {
                continue;
            }
            // FM-33: a soft-deleted row is absent to every read terminal
            // (the server composes the same live-only predicate into every
            // scan WHERE).
            if row.deleted_at.is_some() {
                continue;
            }
            if let Some(idx) = &plan.index_def {
                let mut ok = true;
                for (i, tv) in plan.typed_eq.iter().enumerate() {
                    match row.doc.get(&idx.fields[i]) {
                        Some(v) if !v.is_null() && same_value(v, tv) => {}
                        _ => {
                            ok = false;
                            break;
                        }
                    }
                }
                if !ok {
                    continue;
                }
            }
            if let Some(field) = plan.range_field.as_deref() {
                let v = match row.doc.get(field) {
                    Some(v) if !v.is_null() => v,
                    _ => continue,
                };
                if let Some(bound) = &plan.gt
                    && compare_index_values(v, bound, plan.range_field_pg)
                        != std::cmp::Ordering::Greater
                {
                    continue;
                }
                if let Some(bound) = &plan.gte
                    && compare_index_values(v, bound, plan.range_field_pg)
                        == std::cmp::Ordering::Less
                {
                    continue;
                }
                if let Some(bound) = &plan.lt
                    && compare_index_values(v, bound, plan.range_field_pg)
                        != std::cmp::Ordering::Less
                {
                    continue;
                }
                if let Some(bound) = &plan.lte
                    && compare_index_values(v, bound, plan.range_field_pg)
                        == std::cmp::Ordering::Greater
                {
                    continue;
                }
            }
            if let Some(expr) = &q.filter
                && !matches_filter(expr, &row.doc, fields)
            {
                continue;
            }
            filtered.push(row.clone());
        }
        filtered
    }

    /// `get` terminal — exclusive of every other clause.
    fn execute_get_terminal(
        &self,
        q: &Query,
        id: &str,
        _eq: &[Value],
        _has_range: bool,
    ) -> Result<Value, RtDbError> {
        // Peer-rejection now runs once, up front, in `execute_query`'s call
        // to `check_query_combinations` — see the ENH-028 phase 2 note there.
        // The DSL `get` terminal reuses the point-read primitive so the
        // system-field merge path is shared with the Task 2 helper.
        Ok(self.get(&q.table, id).unwrap_or(Value::Null))
    }

    /// `vectorSearch` terminal — cascade mirror of server `execute_query`.
    /// In-memory replica approximation: there is no pgvector distance model
    /// client-side, so every table doc is a candidate; the carried `filter`
    /// (the db-side `FilterExpr` DSL) narrows the set, capped at `limit`.
    /// This is the same over-approximation the ts/python clients use; result
    /// order is unspecified (no ranking) so callers compare as a set. QA-103:
    /// the previous stub returned `[]` unconditionally, which diverged from
    /// the server (and the other clients) on every non-empty match.
    ///
    /// With `paginate` (ENH-030) the candidate set is the same, but paging
    /// needs a total order the unpaginated path does not: see the in-body note.
    fn execute_vector_search_terminal(
        &self,
        q: &Query,
        vector: &crate::wire::VectorSearchQuery,
        table_def: &TableDef,
        _eq: &[Value],
        _has_range: bool,
    ) -> Result<Value, RtDbError> {
        // Peer-rejection now runs once, up front, in `execute_query`'s call
        // to `check_query_combinations` — see the ENH-028 phase 2 note there.
        let (name, dimensions) = require_vector_index(table_def, &vector.index)?;
        require_dimensions(
            "vectorSearch",
            vector.vector.len(),
            "index",
            name,
            dimensions,
        )?;
        if !(1..=VECTOR_SEARCH_MAX_LIMIT).contains(&vector.limit) {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!("vectorSearch limit must be 1..={VECTOR_SEARCH_MAX_LIMIT}"),
            ));
        }
        if let Some(filter) = &vector.filter {
            validate_filter(filter, table_def)?;
        }
        let mut rows: Vec<Value> = self.collect_all(&q.table);
        if let Some(filter) = &vector.filter {
            rows.retain(|d| matches_filter(filter, d, &table_def.fields));
        }
        if let Some(pag) = &q.paginate {
            // ENH-030. This harness does NOT model pgvector distance, so there
            // is no distance to page by: the paged order is the deterministic
            // `_creationTime` desc / `_id` desc tie-breaker order the server
            // applies UNDER its distance ranking, not a distance ranking. The
            // keyset is therefore `[created_at, id]` (two columns, no rank
            // value) — cursors are minted and consumed by this engine alone,
            // so its shape need not match the server's three-value one.
            //
            // Sorting BEFORE the `limit` truncation is what makes the pool
            // stable: `collect_all` walks a `HashMap`, so truncating first
            // would hand each page a different candidate set.
            let mut ranked: Vec<RankedRow> = rows
                .into_iter()
                .map(|doc| RankedRow::new(None, doc))
                .collect();
            sort_ranked_rows(&mut ranked);
            ranked.truncate(vector.limit as usize);
            return paginate_ranked(pag, ranked, false);
        }
        rows.truncate(vector.limit as usize);
        Ok(Value::Array(rows))
    }

    /// `hybridSearch` terminal — cascade mirror of server `execute_query`.
    /// Standalone terminal like `vectorSearch`/`search`: rejects every other
    /// peer (HYBRID_SEARCH_PEERS = all except self). In-memory replica
    /// approximation: no pgvector distance + ts_rank blend client-side, so
    /// every table doc is a candidate, capped at `limit`. Same
    /// over-approximation the ts/python clients use; result order is
    /// unspecified (no ranking) so callers compare as a set.
    ///
    /// With `paginate` (ENH-030) the page is always EMPTY and carries no
    /// `nextCursor`: see the in-body note.
    fn execute_hybrid_search_terminal(
        &self,
        q: &Query,
        hybrid: &crate::wire::HybridSearchQuery,
        table_def: &TableDef,
        _eq: &[Value],
        _has_range: bool,
    ) -> Result<Value, RtDbError> {
        // Peer-rejection now runs once, up front, in `execute_query`'s call
        // to `check_query_combinations` — see the ENH-028 phase 2 note there.
        validate_query_text("hybridSearch", &hybrid.query)?;
        check_hybrid_vector(table_def, hybrid)?;
        if let Some(pag) = &q.paginate {
            // ENH-030. There is no in-memory ts_rank + distance fusion, so
            // there is no fused score to page by and no honest ordering to
            // invent: a paginated hybrid returns an empty page with no
            // `nextCursor`, the paginated form of the empty result the
            // unpaginated arm would give once ranking mattered. Routing the
            // empty list through `paginate_ranked` keeps the cursor
            // validation identical to the other two ranked terminals.
            return paginate_ranked(pag, Vec::new(), true);
        }
        let mut rows: Vec<Value> = self.collect_all(&q.table);
        rows.truncate(hybrid.limit as usize);
        Ok(Value::Array(rows))
    }

    /// `search` terminal — cascade mirror of server `execute_query`.
    /// In-memory replica approximation, by mode:
    /// - tsquery (the default, and explicit `SearchMode::Tsquery`): there is
    ///   no ts_rank model client-side, so matching approximates the server's
    ///   `websearch_to_tsquery` (FM-31) with plain string ops — quoted
    ///   phrases require their words adjacently, the bare word `or` unions
    ///   adjacent operands, `-term`/`-"phrase"` excludes, and every other
    ///   term must appear (case-insensitively, as a substring of at least
    ///   one indexed field's string value — the pre-FM-31 token-AND
    ///   approximation, so operator-free queries keep their meaning).
    ///   QA-103: the previous stub returned `[]` unconditionally, which
    ///   diverged from the server (and the other clients) on every non-empty
    ///   match.
    /// - trgm (FM-30): case-insensitive substring match (the WHOLE query as
    ///   a contiguous substring of an indexed field's string value), ranked
    ///   by the approximate similarity the three harnesses pin for
    ///   cross-client agreement: query.len()/field.len() per containing
    ///   field, max per doc (a shorter containing field is more similar),
    ///   then created_at desc and id desc tiebreaks. `take` (already capped
    ///   to MAX_TAKE in `run_query`) limits the ranked result.
    ///
    /// `snippet: true` (tsquery mode only — rejected with `trgm`, mirroring
    /// server `compile_search`) attaches a `_searchSnippet` to every hit: a
    /// ≤35-word excerpt over the index's fields with matched words wrapped in
    /// `<mark>…</mark>` (the harness's `ts_headline` approximation). In both
    /// modes the carried `filter` narrows the candidate set.
    ///
    /// With `paginate` (ENH-030) the result is the wire `Paginated` envelope
    /// keyset-paged over `[score, created_at, id]`, all three columns desc.
    /// The trgm arm pages its existing similarity ranking; the tsquery arm,
    /// which returns its matches unranked, scores them with
    /// [`tsquery_score`] first — a total order is what makes paging stable.
    fn execute_search_terminal(
        &self,
        q: &Query,
        search: &crate::wire::SearchQuery,
        table_def: &TableDef,
        _eq: &[Value],
        _has_range: bool,
    ) -> Result<Value, RtDbError> {
        // Peer-rejection now runs once, up front, in `execute_query`'s call
        // to `check_query_combinations` — see the ENH-028 phase 2 note there.
        // Shared prologue (empty query → search index → filter), run
        // before the mode branch so both modes reject identically — mirrors
        // server `compile_search` and the ts/python harnesses.
        validate_query_text("search", &search.query)?;
        let search_not_found = || {
            RtDbError::new(
                ErrorCode::BadRequest,
                format!("search index '{}' not found", search.index),
            )
        };
        let index_def = table_def
            .indexes
            .iter()
            .find(|i| i.name == search.index && i.search)
            .ok_or_else(search_not_found)?;
        let index_fields: Vec<String> = index_def.fields.clone();
        // FM-30: mirrors server `compile_search` — `trgm` mode requires the
        // index to have declared (or been grandfathered) `trgm: true`.
        // Named separately from the "not found" lookup above.
        if search.mode == Some(crate::wire::SearchMode::Trgm) && !index_def.trgm {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!(
                    "search index '{}' does not declare trgm: true — trgm mode requires it",
                    search.index
                ),
            ));
        }
        // `snippet` needs a tsquery tree to highlight; trgm mode matches raw
        // substrings, so the combination is rejected rather than silently
        // ignored. Mirrors server `compile_search`, which runs this check
        // after index resolution but before filter compilation — so this
        // error wins over a filter-validation error, like on the server.
        let snippet = search.snippet.unwrap_or(false);
        if snippet && search.mode == Some(crate::wire::SearchMode::Trgm) {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                "snippet is only supported in tsquery mode",
            ));
        }
        if search.rank_mode.is_some() && search.mode == Some(crate::wire::SearchMode::Trgm) {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                "rankMode is only supported in tsquery mode",
            ));
        }
        if let Some(min) = search.min_similarity {
            if search.mode != Some(crate::wire::SearchMode::Trgm) {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    "minSimilarity is only supported in trgm mode",
                ));
            }
            if !(0.0..=1.0).contains(&min) {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    "minSimilarity must be between 0 and 1",
                ));
            }
        }
        if let Some(filter) = &search.filter {
            validate_filter(filter, table_def)?;
        }
        let mut rows: Vec<Value> = self.collect_all(&q.table);
        if search.mode == Some(crate::wire::SearchMode::Trgm) {
            if let Some(filter) = &search.filter {
                rows.retain(|d| matches_filter(filter, d, &table_def.fields));
            }
            let needle = search.query.to_lowercase();
            let query_len = search.query.len();
            let mut scored: Vec<(f64, i64, String, Value)> = Vec::new();
            for doc in rows {
                let mut best: Option<f64> = None;
                for field in &index_fields {
                    if let Some(text) = doc.get(field).and_then(Value::as_str)
                        && text.to_lowercase().contains(&needle)
                    {
                        // Empty fields cannot contain a non-empty query;
                        // the 0.0 guard only pins the empty-query-on-empty
                        // field case to a finite score instead of NaN.
                        let score = if text.is_empty() {
                            0.0
                        } else {
                            query_len as f64 / text.len() as f64
                        };
                        best = Some(best.map_or(score, |b: f64| b.max(score)));
                    }
                }
                if let Some(score) = best.filter(|s| search.min_similarity.is_none_or(|m| *s >= m))
                {
                    let created_at = doc
                        .get("_creationTime")
                        .and_then(Value::as_i64)
                        .unwrap_or(i64::MIN);
                    let id = doc
                        .get("_id")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string();
                    scored.push((score, created_at, id, doc));
                }
            }
            scored.sort_by(|a, b| {
                b.0.total_cmp(&a.0)
                    .then_with(|| b.1.cmp(&a.1))
                    .then_with(|| b.2.cmp(&a.2))
            });
            if let Some(pag) = &q.paginate {
                // ENH-030: this arm already ranks by the similarity stand-in,
                // so paging keysets over that same `[score, created_at, id]`
                // order — the ordering the rows are already in.
                let mut ranked = Vec::with_capacity(scored.len());
                for (score, _, _, doc) in scored {
                    ranked.push(RankedRow::new(Some(rank_value(score)?), doc));
                }
                return paginate_ranked(pag, ranked, true);
            }
            let limit = q.take.map(|t| t as usize).unwrap_or(MAX_TAKE);
            scored.truncate(limit);
            return Ok(Value::Array(
                scored.into_iter().map(|(_, _, _, doc)| doc).collect(),
            ));
        }
        // tsquery (default) mode — websearch operator approximation (FM-31).
        // A doc matches when no excluded operand hits and every or-group has
        // at least one operand hitting some indexed field; plain terms keep
        // the pre-FM-31 token-AND meaning (each term a case-insensitive
        // substring of some indexed field).
        let parsed = parse_websearch_query(&search.query);
        rows.retain(|doc| {
            let texts = search_field_texts(doc, &index_fields);
            !parsed
                .excluded
                .iter()
                .any(|op| search_operand_matches(op, &texts))
                && parsed
                    .groups
                    .iter()
                    .all(|g| g.iter().any(|op| search_operand_matches(op, &texts)))
        });
        if let Some(filter) = &search.filter {
            rows.retain(|d| matches_filter(filter, d, &table_def.fields));
        }
        if snippet {
            attach_search_snippets(&mut rows, &index_fields, &parsed);
        }
        if let Some(pag) = &q.paginate {
            // ENH-030. The unpaginated tsquery arm returns its matches in
            // `HashMap` iteration order — no ranking at all — and paging needs
            // a total order, so the paginated path scores each hit with the
            // relevance stand-in the ts and swift engines pin
            // ([`tsquery_score`]) and pages the resulting
            // `[score, created_at, id]` order. The unpaginated arm above is
            // deliberately left as it was.
            let lexemes = positive_lexemes(&parsed);
            let positives: std::collections::HashSet<&str> =
                lexemes.iter().map(String::as_str).collect();
            let mut ranked: Vec<RankedRow> = rows
                .into_iter()
                .map(|doc| {
                    let score = tsquery_score(&doc, &index_fields, &positives);
                    RankedRow::new(Some(Value::Number(serde_json::Number::from(score))), doc)
                })
                .collect();
            sort_ranked_rows(&mut ranked);
            return paginate_ranked(pag, ranked, true);
        }
        Ok(Value::Array(rows))
    }

    /// `count` terminal — short-circuits before the sort (the count is the
    /// cardinality of the filtered set, regardless of ordering).
    fn execute_count_terminal(&self, filtered: &[StoredRow]) -> Result<Value, RtDbError> {
        Ok(Value::Number(serde_json::Number::from(
            filtered.len() as i64
        )))
    }

    /// `distinct` terminal: unique values of the index field immediately
    /// after the eq prefix over the matching set, sorted ascending, capped
    /// by MAX_TAKE. Ports ts `executeQuery` :1355-1382 and the server's
    /// distinct arm. Null index values are included once (DISTINCT over a
    /// nullable column keeps a single NULL, sorted last in ASC).
    fn execute_distinct_terminal(
        &self,
        table_def: &TableDef,
        index_def: Option<&IndexDef>,
        typed_eq: &[Value],
        filtered: &[StoredRow],
    ) -> Result<Value, RtDbError> {
        let idx = index_def.ok_or_else(|| {
            RtDbError::new(
                ErrorCode::BadRequest,
                "distinct requires an index field beyond the eq prefix",
            )
        })?;
        if typed_eq.len() >= idx.fields.len() {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                "distinct requires an index field beyond the eq prefix",
            ));
        }
        let field = idx.fields[typed_eq.len()].as_str();
        let field_pg = table_def
            .fields
            .get(field)
            .and_then(|ty| index_column_type(ty).ok())
            .map(|it| it.pg)
            .unwrap_or(PgType::Text);
        // RT-014: an int64 field projects as decimal strings, ordered and
        // capped as numbers.
        let field_is_int64 = field_pg == PgType::Int64;
        let mut seen: BTreeSet<String> = BTreeSet::new();
        let mut values: Vec<Value> = Vec::new();
        for row in filtered {
            // An absent optional field stores SQL NULL, and DISTINCT keeps
            // one NULL row (the corpus README's documented semantics);
            // `compare_index_values` sorts the null last in ASC.
            let v = row.doc.get(field).cloned().unwrap_or(Value::Null);
            let v = if field_is_int64 {
                int64_distinct_value(v)
            } else {
                v
            };
            // Canonical JSON key so equal scalars dedupe.
            if seen.insert(value_key(&v)) {
                values.push(v);
            }
        }
        values.sort_by(|a, b| compare_index_values(a, b, field_pg));
        let out: Vec<Value> = values.into_iter().take(MAX_TAKE).collect();
        Ok(Value::Array(out))
    }

    /// `collect` tail of `run_query` — the fallthrough after every standalone
    /// terminal: `unique` (PreconditionFailed on >1 match), `first`, or
    /// `take`-bounded `collect`. Mirrors the server/ts/python
    /// `executeCollect` terminal.
    fn execute_collect_terminal(
        &self,
        q: &Query,
        filtered: Vec<StoredRow>,
    ) -> Result<Value, RtDbError> {
        if q.unique {
            if filtered.len() > 1 {
                return Err(RtDbError::new(
                    ErrorCode::PreconditionFailed,
                    "unique query matched multiple documents",
                ));
            }
            return Ok(filtered.first().map(merge_doc).unwrap_or(Value::Null));
        }
        if q.first {
            return Ok(filtered.first().map(merge_doc).unwrap_or(Value::Null));
        }

        let limit = q.take.map(|t| t as usize).unwrap_or(MAX_TAKE);
        let out: Vec<Value> = filtered
            .into_iter()
            .take(limit)
            .map(|row| merge_doc(&row))
            .collect();
        Ok(Value::Array(out))
    }
}

const VECTOR_SEARCH_MAX_LIMIT: u32 = 256;

/// The named vector index of `table_def`, with its dimension count.
fn require_vector_index<'a>(
    table_def: &'a TableDef,
    name: &str,
) -> Result<(&'a str, u32), RtDbError> {
    table_def
        .indexes
        .iter()
        .filter(|index| index.name == name)
        .find_map(|index| {
            let spec = index.vector.as_ref()?;
            Some((index.name.as_str(), spec.dimensions))
        })
        .ok_or_else(|| {
            RtDbError::new(
                ErrorCode::BadRequest,
                format!("vector index '{name}' not found"),
            )
        })
}

/// The server's query-vector length check; `terminal` and `noun` are its wording.
fn require_dimensions(
    terminal: &str,
    length: usize,
    noun: &str,
    name: &str,
    dimensions: u32,
) -> Result<(), RtDbError> {
    if length == dimensions as usize {
        return Ok(());
    }
    Err(RtDbError::new(
        ErrorCode::BadRequest,
        format!("{terminal} vector length {length} != {noun} '{name}' dimensions {dimensions}"),
    ))
}

fn check_hybrid_vector(
    table_def: &TableDef,
    hybrid: &crate::wire::HybridSearchQuery,
) -> Result<(), RtDbError> {
    let (name, dimensions) = match &hybrid.vector_index {
        Some(name) => require_vector_index(table_def, name)?,
        None => table_def
            .indexes
            .iter()
            .find_map(|index| {
                let spec = index.vector.as_ref()?;
                Some((index.name.as_str(), spec.dimensions))
            })
            .ok_or_else(|| {
                RtDbError::new(
                    ErrorCode::BadRequest,
                    "hybrid search requires both a search index and a vector index on the table",
                )
            })?,
    };
    require_dimensions(
        "hybridSearch",
        hybrid.vector.len(),
        "vector index",
        name,
        dimensions,
    )?;
    if hybrid.limit as usize > MAX_TAKE {
        return Err(RtDbError::new(
            ErrorCode::BadRequest,
            format!("hybridSearch limit exceeds maximum of {MAX_TAKE}"),
        ));
    }
    Ok(())
}

/// The text checks `search` and `hybridSearch` share; `terminal` opens the
/// message. Mirrors `server/src/query/search.rs::validate_query_text`.
fn validate_query_text(terminal: &str, text: &str) -> Result<(), RtDbError> {
    let problem = if text.trim().is_empty() {
        "must not be empty".to_string()
    } else if text.len() > MAX_SEARCH_QUERY_BYTES {
        // SEC-007: bound the raw text before any work happens on it.
        format!("must be at most {MAX_SEARCH_QUERY_BYTES} bytes")
    } else if text.contains('\0') {
        // Postgres text cannot carry U+0000 (RT-012).
        "must not contain NUL (U+0000)".to_string()
    } else {
        return Ok(());
    };
    Err(RtDbError::new(
        ErrorCode::BadRequest,
        format!("{terminal} query text {problem}"),
    ))
}

/// Dedup key of an index value. A number column is float8 on the server, so
/// `1` and `1.0` are one value.
fn value_key(v: &Value) -> String {
    match v {
        Value::Number(n) => n
            .as_f64()
            .map_or_else(|| n.to_string(), |f| (f + 0.0).to_string()),
        other => other.to_string(),
    }
}

/// Index-value equality, comparing numbers by value like the server's float8
/// column.
pub(in crate::in_memory) fn same_value(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(_), Value::Number(_)) => {
            compare_index_values(a, b, PgType::Number) == std::cmp::Ordering::Equal
        }
        _ => a == b,
    }
}

/// Build the clause-presence set for `q`. Defined once in
/// `par_rt_db_core::query` (ARC-007) so the in-memory engine and the server
/// cannot drift; this thin wrapper keeps the internal call sites unchanged.
fn query_clauses(q: &Query) -> std::collections::HashSet<&'static str> {
    par_rt_db_core::query::query_clauses(q)
}

/// The distinct terminal's int64 projection (RT-014): mirrors the server's
/// `to_jsonb("col"::text)` — a decimal string. Stored int64 values already
/// are decimal strings (the int64 wire convention), so only a JSON number
/// canonicalizes, through `i64`.
fn int64_distinct_value(v: Value) -> Value {
    match v {
        Value::Number(n) => Value::String(match n.as_i64() {
            Some(i) => i.to_string(),
            None => n.to_string(),
        }),
        other => other,
    }
}

/// ENH-028 phase 2: the single combination check for the in-memory engine,
/// replacing the hand-written per-terminal ladder with one call into the
/// table-driven evaluator shared with the server
/// (`par_rt_db_core::query_combinations`, itself driven by
/// `wire-corpus/query-combinations.json`, the cross-runner semantics
/// corpus). Declaration order in the JSON only decides which message a
/// multi-violation query gets — accept/reject is unaffected — so calling
/// this once up front (rather than per-terminal) does not change behavior;
/// see the module doc on `par_rt_db_core::query_combinations`.
fn check_query_combinations(q: &Query) -> Result<(), RtDbError> {
    let present = query_clauses(q);
    par_rt_db_core::query_combinations::check_query_combinations(&present)
        .map_err(|violation| RtDbError::new(ErrorCode::BadRequest, violation.message))
}

/// Everything the row scan needs besides the query itself: the resolved
/// index, the type-checked eq prefix, and the coerced range bounds. Produced
/// once by `prepare_scan`, consumed by `fetch_filtered_rows` /
/// `sort_filtered_rows` / `execute_paginate_terminal`. Mirrors the ts/python
/// engines' `ScanPlan` / `_ScanPlan`.
struct ScanPlan {
    index_def: Option<IndexDef>,
    typed_eq: Vec<Value>,
    range_field: Option<String>,
    range_field_pg: PgType,
    gt: Option<Value>,
    gte: Option<Value>,
    lt: Option<Value>,
    lte: Option<Value>,
}

/// Index resolution, eq-prefix binding, range-bound coercion, and one-time
/// filter validation — everything the row scan needs before touching a row.
/// Mirrors the ts/python engines' `prepareScan` / `_prepare_scan`.
fn prepare_scan(
    q: &Query,
    table_def: &TableDef,
    eq: &[Value],
    has_range: bool,
) -> Result<ScanPlan, RtDbError> {
    // Resolve index — required for `eq` and for any range bound.
    let index_def: Option<IndexDef> = match &q.index {
        Some(name) => Some(require_index(table_def, name)?.clone()),
        None if !eq.is_empty() => {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                "eq requires an index",
            ));
        }
        _ => None,
    };

    // A vector index has no column to order or filter by.
    if let Some(idx) = &index_def
        && idx.vector.is_some()
    {
        return Err(RtDbError::new(
            ErrorCode::BadRequest,
            format!("index {} is a vector index; use vectorSearch", idx.name),
        ));
    }

    // eq-arity check (server `eq_binds` length guard at :1033-1038).
    if let Some(idx) = &index_def
        && eq.len() > idx.fields.len()
    {
        return Err(RtDbError::new(
            ErrorCode::BadRequest,
            format!(
                "index '{}' expects at most {} eq value(s), got {}",
                idx.name,
                idx.fields.len(),
                eq.len()
            ),
        ));
    }

    // Type-check each eq prefix bind positionally.
    let typed_eq: Vec<Value> = match &index_def {
        Some(idx) => {
            let mut out = Vec::with_capacity(eq.len());
            for (i, value) in eq.iter().enumerate() {
                out.push(coerce_index_value(table_def, &idx.fields[i], value)?);
            }
            out
        }
        None => Vec::new(),
    };

    // Range bounds apply to the next index field after the eq prefix.
    let range_field: Option<String> = if has_range {
        let idx = index_def.as_ref().ok_or_else(|| {
            RtDbError::new(ErrorCode::BadRequest, "range bound requires an index")
        })?;
        if eq.len() >= idx.fields.len() {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                "range bound requires a remaining index field after eq",
            ));
        }
        Some(idx.fields[eq.len()].clone())
    } else {
        None
    };
    // The range field's storage type selects the comparison domain for the
    // bound checks below (int64 sorts numerically). `coerce_index_value`
    // already validated indexability when binding each bound, so the lookup
    // is guaranteed to succeed; the `Text` fallback is purely defensive.
    let range_field_pg: PgType = match range_field.as_deref() {
        Some(f) => table_def
            .fields
            .get(f)
            .and_then(|ty| index_column_type(ty).ok())
            .map(|it| it.pg)
            .unwrap_or(PgType::Text),
        None => PgType::Text,
    };
    let gt = match (&q.gt, range_field.as_deref()) {
        (Some(v), Some(f)) => Some(coerce_index_value(table_def, f, v)?),
        _ => None,
    };
    let gte = match (&q.gte, range_field.as_deref()) {
        (Some(v), Some(f)) => Some(coerce_index_value(table_def, f, v)?),
        _ => None,
    };
    let lt = match (&q.lt, range_field.as_deref()) {
        (Some(v), Some(f)) => Some(coerce_index_value(table_def, f, v)?),
        _ => None,
    };
    let lte = match (&q.lte, range_field.as_deref()) {
        (Some(v), Some(f)) => Some(coerce_index_value(table_def, f, v)?),
        _ => None,
    };

    // Compile the filter against the table's declared fields once up front,
    // mirroring the server's compile-then-execute order. Surfaces the
    // BAD_REQUEST cases (unknown field, empty and/or/in, mixed-type `in`
    // values, wrong value-kind) before any row is touched.
    if let Some(filter) = &q.filter {
        validate_filter(filter, table_def)?;
    }
    Ok(ScanPlan {
        index_def,
        typed_eq,
        range_field,
        range_field_pg,
        gt,
        gte,
        lt,
        lte,
    })
}

/// Sorts the filtered set in place by the shared sort columns (unbound index
/// fields after the eq prefix, then `_creationTime`, then `_id`) in direction
/// `dir`. The unique `id` tiebreaker means the order is total — no row is
/// ambiguous relative to another. Mirrors the ts/python engines'
/// `sortFilteredRows` / `_sort_filtered_rows`.
fn sort_filtered_rows(
    filtered: &mut [StoredRow],
    table_def: &TableDef,
    plan: &ScanPlan,
    dir: Order,
) {
    // Per-sort-column storage types — the comparator needs the domain to
    // pick numeric vs lexicographic ordering (int64 indexes store decimal
    // strings, which would otherwise sort lexicographically). The eq prefix
    // and range field have already been validated as indexable by
    // `coerce_index_value`; any remaining index field is schema-declared
    // indexable, so the lookup is total — the `Text` fallback is defensive.
    let sort_field_pgs: Vec<PgType> = match &plan.index_def {
        Some(idx) => idx.fields[plan.typed_eq.len()..]
            .iter()
            .map(|f| {
                table_def
                    .fields
                    .get(f)
                    .and_then(|ty| index_column_type(ty).ok())
                    .map(|it| it.pg)
                    .unwrap_or(PgType::Text)
            })
            .collect(),
        None => Vec::new(),
    };
    filtered.sort_by(|a, b| {
        if let Some(idx) = &plan.index_def {
            for (i, field) in idx.fields[plan.typed_eq.len()..].iter().enumerate() {
                let av = a.doc.get(field).unwrap_or(&Value::Null);
                let bv = b.doc.get(field).unwrap_or(&Value::Null);
                let cmp = compare_index_values(av, bv, sort_field_pgs[i]);
                if cmp != std::cmp::Ordering::Equal {
                    return dir_order(cmp, dir);
                }
            }
        }
        let cmp = a.created_at.cmp(&b.created_at);
        if cmp != std::cmp::Ordering::Equal {
            return dir_order(cmp, dir);
        }
        dir_order(a.id.cmp(&b.id), dir)
    });
}

/// Flip an [`std::cmp::Ordering`] by the query's sort direction: identity for
/// `Asc`, reversed for `Desc`. Used by the sort comparator in
/// [`InMemoryRtDbClient::run_query`] so the same comparison serves either
/// direction. Inline in the TS source (`dir === "desc" ? -cmp : cmp`).
fn dir_order(o: std::cmp::Ordering, dir: Order) -> std::cmp::Ordering {
    match dir {
        Order::Asc => o,
        Order::Desc => o.reverse(),
    }
}

/// Looks up an index by name (BAD_REQUEST if absent). Free function so it's
/// callable without `&self`. Ports `requireIndex`
/// (`ts-client/src/in_memory.ts:1328-1334`).
pub(super) fn require_index<'a>(
    table_def: &'a TableDef,
    name: &str,
) -> Result<&'a IndexDef, RtDbError> {
    table_def
        .indexes
        .iter()
        .find(|i| i.name == name)
        .ok_or_else(|| RtDbError::new(ErrorCode::BadRequest, format!("index '{name}' not found")))
}
