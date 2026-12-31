// The read evaluator — the Go port of rust in_memory/query.rs's run_query
// and its terminal executors (search/vector/hybrid terminals land with the
// search task). Ports the ts/python/rust engines' shared ScanPlan shape.
package inmemory

import (
	"math"
	"math/big"
	"sort"
	"strconv"

	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// EvalQuery is the single query entry the client surface and corpus harness
// call. Returns the terminal result as a JSONValue: get/first/unique → merged
// doc or null; count → number; take/collect → array; paginate → {docs,
// nextCursor?}. Filter validation runs once before any row is touched.
func EvalQuery(s *Store, q wire.Query) (wire.JSONValue, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return evalQueryLocked(s, q)
}

func evalQueryLocked(s *Store, q wire.Query) (wire.JSONValue, error) {
	table, err := requireTable(s, q.Table)
	if err != nil {
		return nil, err
	}
	// The server decodes a null range bound as absent. q is this call's copy,
	// so the caller's query still encodes as it came.
	for _, bound := range []**wire.JSONValue{&q.Gt, &q.Gte, &q.Lt, &q.Lte} {
		if *bound != nil {
			if _, null := (**bound).(wire.Null); null {
				*bound = nil
			}
		}
	}
	// Lookup validation runs before every early return (the same compile-time
	// gate the server runs in compile_query); the aliases it returns admit the
	// projection gate. Expansion runs on the executed result, immediately
	// before projection — the same seam the server's execute_query uses.
	aliases, err := validateLookups(s, &q, table)
	if err != nil {
		return nil, err
	}
	// Projection validation runs before every early return — the same
	// compile-time gate the server runs in compile_query.
	if q.Fields != nil {
		if err := validateProjection(table, q.Fields, aliases); err != nil {
			return nil, err
		}
	}
	result, err := executeQuery(s, &q, table)
	if err != nil {
		return nil, err
	}
	if len(q.Lookups) > 0 {
		result = expandLookups(s, &q, result)
	}
	if q.Fields != nil {
		result = projectResult(result, &q)
	}
	return result, nil
}

func requireTable(s *Store, name string) (*TableDef, error) {
	td, ok := s.tables[name]
	if !ok {
		return nil, rtdberrors.New(rtdberrors.CodeNotFound, "table '"+name+"' does not exist")
	}
	return td, nil
}

func executeQuery(s *Store, q *wire.Query, table *TableDef) (wire.JSONValue, error) {
	hasRange := q.Gt != nil || q.Gte != nil || q.Lt != nil || q.Lte != nil

	if err := checkQueryCombinations(q); err != nil {
		return nil, err
	}
	if q.Take != nil && *q.Take > maxTake {
		return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
			"take exceeds maximum of "+strconv.Itoa(maxTake))
	}

	// get terminal — exclusive of every other clause. Direct row lookup:
	// the engine already holds s.mu here (Store.Get re-locks and would
	// self-deadlock on the non-reentrant mutex).
	if q.Get != nil {
		row, ok := s.docs[rowKey{Table: q.Table, ID: *q.Get}]
		if !ok || row.DeletedAt != nil {
			return wire.Null{}, nil
		}
		return mergeDoc(row), nil
	}

	if q.VectorSearch != nil {
		return executeVectorSearchTerminal(s, q, q.VectorSearch, table)
	}
	if q.HybridSearch != nil {
		return executeHybridSearchTerminal(s, q, q.HybridSearch, table)
	}
	if q.Search != nil {
		return executeSearchTerminal(s, q, q.Search, table)
	}

	plan, err := prepareScan(q, table, hasRange)
	if err != nil {
		return nil, err
	}
	filtered := fetchFilteredRows(s, q, plan, table.Fields)

	if q.Count {
		return wire.Number(formatI64(int64(len(filtered)))), nil
	}
	if q.Distinct {
		return executeDistinctTerminal(table, plan, filtered)
	}
	if q.Aggregate != nil {
		return executeAggregateTerminal(q.Aggregate, table, plan, filtered)
	}

	dir := wire.OrderAsc
	if q.Order != nil {
		dir = *q.Order
	}
	sortFilteredRows(filtered, table, plan, dir)

	if q.Paginate != nil {
		return executePaginateTerminal(q.Paginate, table, filtered, plan, dir)
	}
	return executeCollectTerminal(q, filtered)
}

// fetchFilteredRows runs eq prefix → range → filter over the live rows of the
// table (soft-deleted rows are absent to every read terminal).
func fetchFilteredRows(s *Store, q *wire.Query, plan *scanPlan, fields map[string]FieldType) []*StoredRow {
	var filtered []*StoredRow
	for key, row := range s.docs {
		if key.Table != q.Table || row.DeletedAt != nil {
			continue
		}
		if plan.indexDef != nil {
			ok := true
			for i, tv := range plan.typedEq {
				v, present := row.Doc[plan.indexDef.Fields[i]]
				if !present || isNullValue(v) || !jsonEq(v, tv) {
					ok = false
					break
				}
			}
			if !ok {
				continue
			}
		}
		if plan.rangeField != "" {
			v, present := row.Doc[plan.rangeField]
			if !present || isNullValue(v) {
				continue
			}
			if plan.gt != nil && compareIndexValues(v, plan.gt, plan.rangeFieldPg) != cmpGreater {
				continue
			}
			if plan.gte != nil && compareIndexValues(v, plan.gte, plan.rangeFieldPg) == cmpLess {
				continue
			}
			if plan.lt != nil && compareIndexValues(v, plan.lt, plan.rangeFieldPg) != cmpLess {
				continue
			}
			if plan.lte != nil && compareIndexValues(v, plan.lte, plan.rangeFieldPg) == cmpGreater {
				continue
			}
		}
		if q.Filter != nil && !matchesFilter(q.Filter, row.Doc, fields) {
			continue
		}
		filtered = append(filtered, row)
	}
	return filtered
}

func executeCollectTerminal(q *wire.Query, filtered []*StoredRow) (wire.JSONValue, error) {
	if q.Unique {
		if len(filtered) > 1 {
			return nil, rtdberrors.New(rtdberrors.CodePreconditionFailed,
				"unique query matched multiple documents")
		}
		if len(filtered) == 0 {
			return wire.Null{}, nil
		}
		return mergeDoc(filtered[0]), nil
	}
	if q.First {
		if len(filtered) == 0 {
			return wire.Null{}, nil
		}
		return mergeDoc(filtered[0]), nil
	}
	limit := maxTake
	if q.Take != nil {
		limit = *q.Take
	}
	if limit > maxTake {
		limit = maxTake
	}
	out := make(wire.Array, 0, len(filtered))
	for i, row := range filtered {
		if i >= limit {
			break
		}
		out = append(out, mergeDoc(row))
	}
	return out, nil
}

// scanPlan carries everything the row scan needs besides the query itself.
type scanPlan struct {
	indexDef     *IndexDef
	typedEq      []wire.JSONValue
	rangeField   string
	rangeFieldPg PgType
	gt, gte      wire.JSONValue
	lt, lte      wire.JSONValue
}

// prepareScan resolves the index, binds the eq prefix, coerces the range
// bounds, and validates the filter once — everything before a row is touched.
func prepareScan(q *wire.Query, table *TableDef, hasRange bool) (*scanPlan, error) {
	plan := &scanPlan{}
	var err error
	if q.Index != nil {
		plan.indexDef, err = requireIndex(table, *q.Index)
		if err != nil {
			return nil, err
		}
		// A vector index has no column to order or filter by.
		if plan.indexDef.Vector != nil {
			return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
				"index "+plan.indexDef.Name+" is a vector index; use vectorSearch")
		}
	} else if len(q.Eq) > 0 {
		return nil, rtdberrors.New(rtdberrors.CodeBadRequest, "eq requires an index")
	}
	if plan.indexDef != nil && len(q.Eq) > len(plan.indexDef.Fields) {
		return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
			"index '"+plan.indexDef.Name+"' expects at most "+
				strconv.Itoa(len(plan.indexDef.Fields))+" eq value(s), got "+strconv.Itoa(len(q.Eq)))
	}
	if plan.indexDef != nil {
		for i, value := range q.Eq {
			tv, err := coerceIndexValue(table, plan.indexDef.Fields[i], value)
			if err != nil {
				return nil, err
			}
			plan.typedEq = append(plan.typedEq, tv)
		}
	}
	if hasRange {
		if plan.indexDef == nil {
			return nil, rtdberrors.New(rtdberrors.CodeBadRequest, "range bound requires an index")
		}
		if len(q.Eq) >= len(plan.indexDef.Fields) {
			return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
				"range bound requires a remaining index field after eq")
		}
		plan.rangeField = plan.indexDef.Fields[len(q.Eq)]
		plan.rangeFieldPg = plan.fieldPg(table, plan.rangeField)
		bind := func(v *wire.JSONValue) (wire.JSONValue, error) {
			if v == nil {
				return nil, nil
			}
			return coerceIndexValue(table, plan.rangeField, *v)
		}
		if plan.gt, err = bind(q.Gt); err != nil {
			return nil, err
		}
		if plan.gte, err = bind(q.Gte); err != nil {
			return nil, err
		}
		if plan.lt, err = bind(q.Lt); err != nil {
			return nil, err
		}
		if plan.lte, err = bind(q.Lte); err != nil {
			return nil, err
		}
	}
	if q.Filter != nil {
		if err := validateFilterExpr(q.Filter, table); err != nil {
			return nil, err
		}
	}
	return plan, nil
}

// fieldPg resolves a field's indexed storage type (Text when undeclared or
// non-indexable — the defensive fallback the other engines share).
func (p *scanPlan) fieldPg(table *TableDef, field string) PgType {
	fty, ok := table.Fields[field]
	if !ok {
		return PgText
	}
	it, err := indexColumnType(fty)
	if err != nil {
		return PgText
	}
	return it.Pg
}

func requireIndex(table *TableDef, name string) (*IndexDef, error) {
	for i := range table.Indexes {
		if table.Indexes[i].Name == name {
			return &table.Indexes[i], nil
		}
	}
	return nil, rtdberrors.New(rtdberrors.CodeBadRequest, "index '"+name+"' not found")
}

// sortFilteredRows orders the set by unbound index fields after the eq
// prefix, then _creationTime, then _id — a total order via the id tiebreaker.
func sortFilteredRows(filtered []*StoredRow, table *TableDef, plan *scanPlan, dir wire.Order) {
	var sortFields []string
	var sortPgs []PgType
	if plan.indexDef != nil {
		for _, f := range plan.indexDef.Fields[len(plan.typedEq):] {
			sortFields = append(sortFields, f)
			sortPgs = append(sortPgs, plan.fieldPg(table, f))
		}
	}
	sort.SliceStable(filtered, func(a, b int) bool {
		x, y := filtered[a], filtered[b]
		for i, field := range sortFields {
			av, aok := x.Doc[field]
			bv, bok := y.Doc[field]
			if !aok {
				av = wire.Null{}
			}
			if !bok {
				bv = wire.Null{}
			}
			if c := compareIndexValues(av, bv, sortPgs[i]); c != cmpEqual {
				return dirLess(c, dir)
			}
		}
		if x.CreatedAt != y.CreatedAt {
			if x.CreatedAt < y.CreatedAt {
				return dirLess(cmpLess, dir)
			}
			return dirLess(cmpGreater, dir)
		}
		return dirLess(cmpStrings(x.ID, y.ID), dir)
	})
}

// compareOrder is the three-way result of compareIndexValues.
type compareOrder int

const (
	cmpLess compareOrder = iota - 1
	cmpEqual
	cmpGreater
)

func dirLess(c compareOrder, dir wire.Order) bool {
	if dir == wire.OrderDesc {
		return c == cmpGreater
	}
	return c == cmpLess
}

func cmpStrings(a, b string) compareOrder {
	switch {
	case a < b:
		return cmpLess
	case a > b:
		return cmpGreater
	default:
		return cmpEqual
	}
}

func cmpF64(a, b float64) compareOrder {
	switch {
	case a < b:
		return cmpLess
	case a > b:
		return cmpGreater
	default:
		return cmpEqual
	}
}

func cmpI64(a, b int64) compareOrder {
	switch {
	case a < b:
		return cmpLess
	case a > b:
		return cmpGreater
	default:
		return cmpEqual
	}
}

// compareIndexValues is the null-sorts-last comparison for one index sort
// key: numbers numerically, strings lexicographically, booleans false<true;
// int64 columns parse the decimal strings so they order numerically. Mixed
// kinds compare equal (single-type columns by schema).
func compareIndexValues(a, b wire.JSONValue, pg PgType) compareOrder {
	aNull := isNullValue(a)
	bNull := isNullValue(b)
	if aNull && bNull {
		return cmpEqual
	}
	if aNull {
		return cmpGreater
	}
	if bNull {
		return cmpLess
	}
	if pg == PgInt64 {
		as, _ := a.(wire.String)
		bs, _ := b.(wire.String)
		an, aok := parseI64(string(as))
		bn, bok := parseI64(string(bs))
		if !aok {
			an = -9223372036854775808
		}
		if !bok {
			bn = -9223372036854775808
		}
		return cmpI64(an, bn)
	}
	switch av := a.(type) {
	case wire.Number:
		bv, ok := b.(wire.Number)
		if !ok {
			return cmpEqual
		}
		return cmpF64(jsonNumberF64(av), jsonNumberF64(bv))
	case wire.String:
		bv, ok := b.(wire.String)
		if !ok {
			return cmpEqual
		}
		return cmpStrings(string(av), string(bv))
	case wire.Bool:
		bv, ok := b.(wire.Bool)
		if !ok {
			return cmpEqual
		}
		ab, bb := bool(av), bool(bv)
		switch {
		case !ab && bb:
			return cmpLess
		case ab && !bb:
			return cmpGreater
		default:
			return cmpEqual
		}
	default:
		return cmpEqual
	}
}

// projectionSystemFields are always included; listing one is a no-op.
var projectionSystemFields = [3]string{"_id", "_creationTime", "_version"}

// validateProjection gates a `fields` list: system fields and declared
// fields are always legal, and a lookup alias is legal when lookups are
// present (server validate_projection admits the aliases validate_lookups
// returns).
func validateProjection(table *TableDef, fields []string, lookupAliases []string) error {
	for _, name := range fields {
		if name == "_id" || name == "_creationTime" || name == "_version" {
			continue
		}
		if _, declared := table.Fields[name]; declared {
			continue
		}
		if containsString(lookupAliases, name) {
			continue
		}
		return rtdberrors.New(rtdberrors.CodeBadRequest, "unknown projection field '"+name+"'")
	}
	return nil
}

// containsString is a linear membership test (kept dependency-free).
func containsString(list []string, want string) bool {
	for _, v := range list {
		if v == want {
			return true
		}
	}
	return false
}

// mapResultDocs applies f to every doc-bearing result shape, per the query's
// terminal — never sniffed from the value (a grouped aggregate's rows must
// not be mistaken for docs). Doc-less terminals pass through.
func mapResultDocs(q *wire.Query, result wire.JSONValue, f func(wire.Object)) {
	if q.Count || q.Distinct || q.Aggregate != nil {
		return
	}
	if q.Paginate != nil {
		if obj, ok := result.(wire.Object); ok {
			if docs, ok := obj["docs"].(wire.Array); ok {
				for _, doc := range docs {
					if m, ok := doc.(wire.Object); ok {
						f(m)
					}
				}
			}
		}
		return
	}
	switch t := result.(type) {
	case wire.Object:
		f(t)
	case wire.Array:
		for _, doc := range t {
			if m, ok := doc.(wire.Object); ok {
				f(m)
			}
		}
	}
}

// projectResult applies the fields projection: each doc keeps its
// `_`-prefixed keys (system fields plus synthetics like _searchSnippet) and
// the listed user fields. Sorting and cursors were computed on unprojected
// rows, so cursors still work.
func projectResult(result wire.JSONValue, q *wire.Query) wire.JSONValue {
	if q.Fields == nil {
		return result
	}
	keep := map[string]bool{}
	for _, f := range q.Fields {
		keep[f] = true
	}
	mapResultDocs(q, result, func(doc wire.Object) {
		for k := range doc {
			if stringsHasPrefix(k, "_") || keep[k] {
				continue
			}
			delete(doc, k)
		}
	})
	return result
}

func stringsHasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}

// ====== Lookup expansion (mirrors server `query::lookup`) ======

// At most 4 lookups per query; a fifth is BAD_REQUEST.
const maxLookups = 4

// Hard max of a LookupSpec.cap; above is BAD_REQUEST at compile time (D3 —
// the caller made a static mistake; clamping would hide it).
const maxLookupCap = 1000

// Default per-parent joined-row cap for an id-ARRAY lookup (D2 — truncate).
const defaultLookupCap = 100

// Ceiling on total joined rows materialized per execution; on exceed,
// truncation proceeds in parent-result order (deterministic).
const maxJoinedRows = 8192

// validateLookups is the compile-time lookup validation (mirror of server
// `validate_lookups` / ts `validateLookups`): unknown lookup table →
// NOT_FOUND; field not declared, or not Id/Optional<Id>/Array<Id> →
// BAD_REQUEST; declared Id.table ≠ lookup table → BAD_REQUEST; `as`
// collisions (a `_`-prefixed alias, a declared field name, or another
// lookup's alias) → BAD_REQUEST; cap > 1000 → BAD_REQUEST; > 4 lookups →
// BAD_REQUEST. Returns the aliases the projection gate admits.
func validateLookups(s *Store, q *wire.Query, table *TableDef) ([]string, error) {
	if len(q.Lookups) == 0 {
		return nil, nil
	}
	if len(q.Lookups) > maxLookups {
		return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
			"at most "+strconv.Itoa(maxLookups)+" lookups per query")
	}
	aliases := make([]string, 0, len(q.Lookups))
	for i := range q.Lookups {
		lk := &q.Lookups[i]
		if _, err := requireTable(s, lk.Table); err != nil {
			return nil, err
		}
		ty, declared := table.Fields[lk.Field]
		if !declared {
			return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
				"lookup field '"+lk.Field+"' is not declared on table '"+q.Table+"'")
		}
		inner := &ty
		if inner.Kind == "optional" || inner.Kind == "array" {
			inner = inner.Inner
		}
		if inner.Kind != "id" {
			return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
				"lookup field '"+lk.Field+"' must be declared Id, Optional<Id>, or Array<Id>")
		}
		if inner.Table != lk.Table {
			return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
				"lookup field '"+lk.Field+"' declares Id table '"+inner.Table+
					"' but the lookup names '"+lk.Table+"'")
		}
		if stringsHasPrefix(lk.As, "_") {
			return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
				"lookup alias '"+lk.As+"' must not start with '_'")
		}
		if _, collides := table.Fields[lk.As]; collides {
			return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
				"lookup alias '"+lk.As+"' collides with a declared field")
		}
		if containsString(aliases, lk.As) {
			return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
				"lookup alias '"+lk.As+"' collides with another lookup alias")
		}
		if lk.Cap != nil && *lk.Cap > maxLookupCap {
			return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
				"lookup cap exceeds maximum of "+strconv.Itoa(maxLookupCap))
		}
		aliases = append(aliases, lk.As)
	}
	return aliases, nil
}

func executeDistinctTerminal(table *TableDef, plan *scanPlan, filtered []*StoredRow) (wire.JSONValue, error) {
	if plan.indexDef == nil || len(plan.typedEq) >= len(plan.indexDef.Fields) {
		return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
			"distinct requires an index field beyond the eq prefix")
	}
	field := plan.indexDef.Fields[len(plan.typedEq)]
	fieldPg := plan.fieldPg(table, field)
	// RT-014: an int64 field projects through the decimal-string wire
	// convention (server `to_jsonb("col"::text)`), so values past 2^53 keep
	// precision as strings; the ordering and the cap stay numeric.
	fieldIsInt64 := fieldPg == PgInt64
	seen := map[string]bool{}
	var values wire.Array
	for _, row := range filtered {
		v, present := row.Doc[field]
		if !present {
			v = wire.Null{}
		}
		if fieldIsInt64 {
			v = int64DistinctValue(v)
		}
		key := canonical(numberKey(fieldPg, v))
		if !seen[key] {
			seen[key] = true
			values = append(values, v)
		}
	}
	sort.SliceStable(values, func(a, b int) bool {
		return compareIndexValues(values[a], values[b], fieldPg) == cmpLess
	})
	if len(values) > maxTake {
		values = values[:maxTake]
	}
	return values, nil
}

// aggregateOpAlias is one (alias, op) pair to evaluate — a single-`op` spec
// aliases its one entry by the lowercase op name (matches the server/ts
// `aliased_ops` convention; only load-bearing for the wire-v2 result shapes).
type aggregateOpAlias struct {
	alias string
	op    wire.AggregateOp
}

// isAggAliasChar mirrors the server's/ts's `[A-Za-z0-9_]` alias charset.
func isAggAliasChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'
}

// executeAggregateTerminal ports ts-client's unified `executeAggregateTerminal`
// (in_memory/query.ts): one code path handles the legacy single-`op` scalar/
// grouped shapes and the wire-v2 `aggregates` map / composite `groupBy`
// shapes, dispatching only at the final result-shape choice.
// aggregatePlan is the validated, normalized form of an AggregateSpec that
// executeAggregateTerminal's shaping arms consume: the op/alias list, the
// resolved groupBy fields, and the aggregate field ("" when every op is
// count — counts consume no field).
type aggregatePlan struct {
	ops         []aggregateOpAlias
	groupFields []string
	groupPgs    []PgType
	legacy      bool
	aggField    string
	aggFieldPg  PgType
	having      map[string]wire.HavingCmp
}

// planAggregate validates an AggregateSpec against the scan plan and resolves
// the ops/alias list, groupBy fields, and the aggregate field. All the
// BAD_REQUEST validation (mutual exclusion, alias charset, groupBy
// membership, numeric-field requirements) happens here so the shaping arms
// below can assume a well-formed plan.
func planAggregate(agg *wire.AggregateSpec, table *TableDef, plan *scanPlan) (*aggregatePlan, error) {
	eqLen := len(plan.typedEq)
	// A caller-constructed AggregateSpec (not decoded from JSON) may leave
	// GroupBy nil; normalize to the legacy default the wire form always
	// carries (mirrors AggregateSpec.MarshalJSON's nil -> GroupByBool(false)).
	groupBy := agg.GroupBy
	if groupBy == nil {
		groupBy = wire.GroupByBool(false)
	}

	if agg.Op != "" && len(agg.Aggregates) > 0 {
		return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
			"aggregate op and aggregates are mutually exclusive")
	}
	var ops []aggregateOpAlias
	switch {
	case len(agg.Aggregates) > 0:
		aliases := make([]string, 0, len(agg.Aggregates))
		for alias := range agg.Aggregates {
			aliases = append(aliases, alias)
		}
		sort.Strings(aliases)
		for _, alias := range aliases {
			ops = append(ops, aggregateOpAlias{alias: alias, op: agg.Aggregates[alias]})
		}
	case agg.Op != "":
		ops = []aggregateOpAlias{{alias: string(agg.Op), op: agg.Op}}
	}
	if len(ops) == 0 {
		return nil, rtdberrors.New(rtdberrors.CodeBadRequest, "aggregate requires op or aggregates")
	}
	for _, o := range ops {
		if len(o.alias) == 0 || len(o.alias) > 64 {
			return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
				"aggregates alias must be 1-64 characters")
		}
		for i := 0; i < len(o.alias); i++ {
			if !isAggAliasChar(o.alias[i]) {
				return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
					"aggregates alias may contain only [A-Za-z0-9_]")
			}
		}
	}
	needsField := false
	for _, o := range ops {
		if o.op != wire.AggCount {
			needsField = true
			break
		}
	}
	_, legacyGroupBool := groupBy.(wire.GroupByBool)
	legacy := agg.Op != "" && len(agg.Aggregates) == 0 && legacyGroupBool

	var groupFields []string
	switch gb := groupBy.(type) {
	case wire.GroupByBool:
		if bool(gb) {
			if plan.indexDef == nil || eqLen >= len(plan.indexDef.Fields) {
				return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
					"aggregate groupBy requires an index field beyond the eq prefix")
			}
			groupFields = []string{plan.indexDef.Fields[eqLen]}
		}
	case wire.GroupByFields:
		groupFields = []string(gb)
		if len(groupFields) == 0 {
			return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
				"aggregate groupBy list must not be empty")
		}
	}
	if len(groupFields) > 0 {
		if plan.indexDef == nil {
			return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
				"aggregate groupBy requires an index field beyond the eq prefix")
		}
		for _, field := range groupFields {
			found := false
			for _, f := range plan.indexDef.Fields {
				if f == field {
					found = true
					break
				}
			}
			if !found {
				return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
					"aggregate groupBy field is not a declared index field")
			}
		}
	}
	seenGroups := make(map[string]bool, len(groupFields))
	for _, field := range groupFields {
		if seenGroups[field] {
			return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
				"aggregate groupBy field '"+field+"' is listed more than once")
		}
		seenGroups[field] = true
	}

	var aggField string
	if needsField {
		if plan.indexDef == nil {
			return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
				"aggregate requires an index field beyond the eq prefix")
		}
		for _, f := range plan.indexDef.Fields[eqLen:] {
			inGroup := false
			for _, g := range groupFields {
				if g == f {
					inGroup = true
					break
				}
			}
			if !inGroup {
				aggField = f
				break
			}
		}
		if aggField == "" {
			return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
				"aggregate requires an index field beyond the eq prefix")
		}
		aggFieldPg := plan.fieldPg(table, aggField)
		for _, o := range ops {
			if (o.op == wire.AggSum || o.op == wire.AggAvg) && aggFieldPg != PgNumber && aggFieldPg != PgInt64 {
				return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
					"aggregate op "+string(o.op)+" requires a numeric index field")
			}
		}
		if gb, ok := groupBy.(wire.GroupByBool); ok && bool(gb) &&
			eqLen+1 >= len(plan.indexDef.Fields) {
			return nil, rtdberrors.New(rtdberrors.CodeBadRequest,
				"aggregate groupBy requires two index fields beyond the eq prefix")
		}
	}
	aggFieldPg := PgText
	if aggField != "" {
		aggFieldPg = plan.fieldPg(table, aggField)
	}
	groupPgs := make([]PgType, len(groupFields))
	for i, f := range groupFields {
		groupPgs[i] = plan.fieldPg(table, f)
	}
	if err := validateHaving(agg.Having, ops, len(groupFields) > 0, aggFieldPg); err != nil {
		return nil, err
	}
	return &aggregatePlan{
		having:      agg.Having,
		ops:         ops,
		groupFields: groupFields,
		groupPgs:    groupPgs,
		legacy:      legacy,
		aggField:    aggField,
		aggFieldPg:  aggFieldPg,
	}, nil
}

// validateHaving applies the server's build_having BAD_REQUEST gates:
// requires a grouped spec, a non-empty map, known names, at least one bound
// each, and a numeric aggregate for the field-bearing ops.
func validateHaving(having map[string]wire.HavingCmp, ops []aggregateOpAlias, grouped bool, aggPg PgType) error {
	if having == nil {
		return nil
	}
	bad := func(msg string) error { return rtdberrors.New(rtdberrors.CodeBadRequest, msg) }
	if !grouped {
		return bad("aggregate having requires groupBy")
	}
	if len(having) == 0 {
		return bad("aggregate having must not be empty")
	}
	for name, cmp := range having {
		var op wire.AggregateOp
		found := false
		for _, o := range ops {
			if o.alias == name {
				op, found = o.op, true
			}
		}
		if !found {
			return bad("aggregate having references unknown aggregate '" + name + "'")
		}
		if !cmp.HasBound() {
			return bad("aggregate having '" + name + "' needs at least one bound")
		}
		if op != wire.AggCount && aggPg != PgNumber && aggPg != PgInt64 {
			return bad("aggregate having '" + name + "' requires a numeric aggregate")
		}
	}
	return nil
}

// executeAggregateTerminal ports ts-client's unified `executeAggregateTerminal`
// (in_memory/query.ts): one code path handles the legacy single-`op` scalar/
// grouped shapes and the wire-v2 `aggregates` map / composite `groupBy`
// shapes, dispatching only at the final result-shape choice.
func executeAggregateTerminal(agg *wire.AggregateSpec, table *TableDef, plan *scanPlan, filtered []*StoredRow) (wire.JSONValue, error) {
	ap, err := planAggregate(agg, table, plan)
	if err != nil {
		return nil, err
	}

	evaluate := func(rows []*StoredRow, op wire.AggregateOp) (wire.JSONValue, error) {
		if op == wire.AggCount {
			return wire.Number(formatI64(int64(len(rows)))), nil
		}
		var values wire.Array
		for _, row := range rows {
			if v, present := row.Doc[ap.aggField]; present && !isNullValue(v) {
				values = append(values, v)
			}
		}
		if len(values) == 0 {
			return wire.Null{}, nil
		}
		return applyAggregate(op, values, ap.aggFieldPg)
	}

	if len(ap.groupFields) > 0 {
		return aggregateGrouped(ap, filtered, evaluate)
	}
	return aggregateScalar(ap, filtered, evaluate)
}

// aggregateGrouped shapes the grouped result: one row per group, sorted by
// key ascending (legacy emits {key, value}; wire-v2 emits {keys, values}),
// capped by maxTake.
// normalizeGroupKey mirrors the server's aggregate group projection (RT-105):
// a grouped key over an int64 index column is a decimal STRING on the wire
// (the server projects the group column through ::text), in both the legacy
// {key,value} and wire-v2 {keys,values} shapes. Docs may hold an integral JSON
// number on an int64 field, so numbers normalize before dedupe — the server's
// GROUP BY runs over the typed bigint column, where 42 and "42" are one group.
func normalizeGroupKey(pg PgType, v wire.JSONValue) wire.JSONValue {
	num, ok := v.(wire.Number)
	if !ok || pg != PgInt64 {
		return v
	}
	if i, err := strconv.ParseInt(string(num), 10, 64); err == nil {
		return wire.String(strconv.FormatInt(i, 10))
	}
	return v
}

// numberKey is the distinct/group key form of a value: a number column is
// float8 on the server, where 2 and 2.0 (and -0 and 0) are one value. Only the
// key is normalized; the emitted value stays the first one seen.
func numberKey(pg PgType, v wire.JSONValue) wire.JSONValue {
	num, ok := v.(wire.Number)
	if !ok || pg != PgNumber {
		return v
	}
	f, err := strconv.ParseFloat(string(num), 64)
	if err != nil {
		return v
	}
	if f == 0 {
		f = 0
	}
	return wire.Number(strconv.FormatFloat(f, 'g', -1, 64))
}

func aggregateGrouped(ap *aggregatePlan, filtered []*StoredRow, evaluate func([]*StoredRow, wire.AggregateOp) (wire.JSONValue, error)) (wire.JSONValue, error) {
	type groupEntry struct {
		keys []wire.JSONValue
		rows []*StoredRow
	}
	var groups []groupEntry
	groupIndex := map[string]int{}
	for _, row := range filtered {
		keys := make([]wire.JSONValue, len(ap.groupFields))
		var keyParts []byte
		for i, f := range ap.groupFields {
			v, present := row.Doc[f]
			if !present {
				v = wire.Null{}
			}
			keys[i] = normalizeGroupKey(ap.groupPgs[i], v)
			keyParts = append(keyParts, canonical(numberKey(ap.groupPgs[i], keys[i]))...)
			keyParts = append(keyParts, 0x1f)
		}
		key := string(keyParts)
		i, seen := groupIndex[key]
		if !seen {
			i = len(groups)
			groupIndex[key] = i
			groups = append(groups, groupEntry{keys: keys})
		}
		groups[i].rows = append(groups[i].rows, row)
	}
	sort.SliceStable(groups, func(a, b int) bool {
		for i := range ap.groupFields {
			c := compareIndexValues(groups[a].keys[i], groups[b].keys[i], ap.groupPgs[i])
			if c != cmpEqual {
				return c == cmpLess
			}
		}
		return false
	})
	out := make(wire.Array, 0, len(groups))
	for _, g := range groups {
		var row wire.Object
		if ap.legacy {
			value, err := evaluate(g.rows, ap.ops[0].op)
			if err != nil {
				return nil, err
			}
			row = wire.Object{"key": g.keys[0], "value": value}
		} else {
			values := wire.Object{}
			for _, o := range ap.ops {
				value, err := evaluate(g.rows, o.op)
				if err != nil {
					return nil, err
				}
				values[o.alias] = value
			}
			row = wire.Object{"keys": wire.Array(g.keys), "values": values}
		}
		if havingKeeps(ap.having, row) {
			out = append(out, row)
		}
	}
	// The cap applies AFTER having; a capped result carries the marker.
	if len(out) > maxTake {
		return wire.Object{"groups": out[:maxTake], "truncated": wire.Bool(true)}, nil
	}
	return out, nil
}

// havingKeeps reports whether a grouped row satisfies every having entry. A
// non-numeric (null) aggregate fails, like SQL.
func havingKeeps(having map[string]wire.HavingCmp, row wire.Object) bool {
	for name, cmp := range having {
		cell, ok := row["value"]
		if values, multi := row["values"].(wire.Object); multi {
			cell, ok = values[name]
		}
		if !ok {
			return false
		}
		var f float64
		var err error
		switch c := cell.(type) {
		case wire.Number:
			f, err = strconv.ParseFloat(string(c), 64)
		case wire.String:
			f, err = strconv.ParseFloat(string(c), 64)
		default:
			return false
		}
		if err != nil || !cmp.Matches(f) {
			return false
		}
	}
	return true
}

// aggregateScalar shapes the ungrouped result: a single evaluated object
// (legacy: the bare value; wire-v2: one {alias: value} entry per op).
func aggregateScalar(ap *aggregatePlan, filtered []*StoredRow, evaluate func([]*StoredRow, wire.AggregateOp) (wire.JSONValue, error)) (wire.JSONValue, error) {
	if ap.legacy {
		return evaluate(filtered, ap.ops[0].op)
	}
	out := wire.Object{}
	for _, o := range ap.ops {
		v, err := evaluate(filtered, o.op)
		if err != nil {
			return nil, err
		}
		out[o.alias] = v
	}
	return out, nil
}

// applyAggregate applies one aggregate op over a non-empty value set:
// SUM over an int64 field reduces exactly over the decimal strings and
// projects the exact decimal string (the int64 wire convention — the server
// casts OP("col")::text; a JSON number is an IEEE-754 double past 2^53);
// other SUM/AVG reduce numerically (int64 values parsed from decimal
// strings); MIN/MAX pick the extreme per compareIndexValues. A sum/avg whose
// double result is non-finite is BadRequest "value out of range" (RT-014:
// the server's Postgres 22003 mapping).
func applyAggregate(op wire.AggregateOp, values wire.Array, pg PgType) (wire.JSONValue, error) {
	switch op {
	case wire.AggSum:
		if pg == PgInt64 {
			// math/big is unbounded, matching the server's numeric exactly.
			total := new(big.Int)
			for _, v := range values {
				s, ok := v.(wire.String)
				if !ok {
					return f64Aggregate(op, values, pg)
				}
				n, ok := new(big.Int).SetString(string(s), 10)
				if !ok {
					return f64Aggregate(op, values, pg)
				}
				total.Add(total, n)
			}
			return wire.String(total.String()), nil
		}
		return f64Aggregate(op, values, pg)
	case wire.AggAvg:
		return f64Aggregate(op, values, pg)
	case wire.AggMin, wire.AggMax:
		best := values[0]
		for _, v := range values[1:] {
			c := compareIndexValues(v, best, pg)
			if (op == wire.AggMin && c == cmpLess) || (op == wire.AggMax && c == cmpGreater) {
				best = v
			}
		}
		return best, nil
	default: // count over provided values
		return wire.Number(formatI64(int64(len(values)))), nil
	}
}

// f64Aggregate is the numeric reduction shared by number-field SUM/AVG and
// int64 AVG (a fractional mean has no int64 representation — documented f64
// form). RT-014: a non-finite result (double overflow) mirrors the server's
// Postgres 22003 mapping — BadRequest "value out of range" — where the
// engines previously emitted JSON null.
// f64Number is the wire form of a computed SUM/AVG result: the server computes
// these in SQL numeric/f64 and serde serializes the IEEE double, so an integral
// result is float-spelled (8.0, never 8 — RT-105 corpus). MIN/MAX and count
// keep their column-value/spelling projections instead.
func f64Number(f float64) wire.Number {
	if f == math.Trunc(f) && math.Abs(f) < 1e15 {
		return wire.Number(strconv.FormatInt(int64(f), 10) + ".0")
	}
	return wire.Number(strconv.FormatFloat(f, 'g', -1, 64))
}

func f64Aggregate(op wire.AggregateOp, values wire.Array, pg PgType) (wire.JSONValue, error) {
	var sum float64
	for _, v := range values {
		sum += numericValue(v, pg)
	}
	result := sum
	if op == wire.AggAvg {
		result = sum / float64(len(values))
	}
	if isInfOrNaN(result) {
		return nil, rtdberrors.New(rtdberrors.CodeBadRequest, "value out of range")
	}
	return f64Number(result), nil
}

// int64DistinctValue is the distinct terminal's int64 projection (RT-014):
// mirrors the server's `to_jsonb("col"::text)` — a decimal string. Stored
// int64 values already are decimal strings (the int64 wire convention), so
// strings pass through unchanged; a JSON number canonicalizes through big.Int.
func int64DistinctValue(v wire.JSONValue) wire.JSONValue {
	switch t := v.(type) {
	case wire.Null:
		return wire.Null{}
	case wire.String:
		return v
	case wire.Number:
		n, ok := new(big.Int).SetString(string(t), 10)
		if !ok {
			return v
		}
		return wire.String(n.String())
	default:
		return v
	}
}

func numericValue(v wire.JSONValue, pg PgType) float64 {
	if pg == PgInt64 {
		s, ok := v.(wire.String)
		if !ok {
			return 0
		}
		f, err := strconv.ParseFloat(string(s), 64)
		if err != nil {
			return 0
		}
		return f
	}
	n, ok := v.(wire.Number)
	if !ok {
		return 0
	}
	return jsonNumberF64(n)
}

// isArrayLookup reports whether the declared field type makes the lookup
// array-form (Array<Id>) rather than single-form (Id / Optional<Id>).
// Validation has already pinned the field to one of the three accepted
// shapes.
func isArrayLookup(ty *FieldType) bool {
	return ty.Kind == "array"
}

// expandLookups is the execute-time expansion (mirror of server
// `expand_lookups` / ts `expandLookups`): per lookup, collect the distinct
// ids across the result docs, fetch the visible (non-soft-deleted) child
// rows once, then fan out in memory — declared id-array order, dangling ids
// dropped, `cap` truncation, and a deterministic maxJoinedRows ceiling in
// parent-result order. The in-memory harness models no principal, so joined
// rows carry no per-row authorization predicates (the server appends them to
// its batched fetch). Caller holds s.mu.
func expandLookups(s *Store, q *wire.Query, result wire.JSONValue) wire.JSONValue {
	docs := lookupResultDocs(q, result)
	for i := range q.Lookups {
		lk := &q.Lookups[i]
		table := s.tables[q.Table]
		ty, declared := table.Fields[lk.Field]
		if !declared {
			return result
		}
		arrayForm := isArrayLookup(&ty)
		// Distinct ids across the result set, first-seen order.
		var ids []string
		seen := map[string]bool{}
		for _, doc := range docs {
			collectFieldIDs(doc[lk.Field], &ids, seen)
		}
		// One in-memory fetch: visible child rows by id (FM-33: stamped rows
		// are invisible, exactly as to the parent terminals).
		fetched := map[string]wire.Object{}
		for _, id := range ids {
			row, ok := s.docs[rowKey{Table: lk.Table, ID: id}]
			if ok && row.DeletedAt == nil {
				fetched[id] = mergeDoc(row)
			}
		}
		cap := defaultLookupCap
		if lk.Cap != nil {
			cap = *lk.Cap
		}
		budget := maxJoinedRows
		for _, doc := range docs {
			switch v := doc[lk.Field].(type) {
			case wire.String:
				var joined wire.Object
				if budget > 0 {
					joined = fetched[string(v)]
				}
				if joined != nil {
					budget--
				}
				if joined != nil {
					doc[lk.As] = joined
				} else {
					doc[lk.As] = wire.Null{}
				}
			case wire.Array:
				out := wire.Array{}
				for _, idv := range v {
					if len(out) >= cap || budget == 0 {
						break
					}
					id, ok := idv.(wire.String)
					if !ok {
						continue
					}
					if joined, ok := fetched[string(id)]; ok {
						out = append(out, joined)
						budget--
					}
				}
				doc[lk.As] = out
			default:
				// Absent/null field on the parent: single form reads as null;
				// array form reads as an empty array (no ids).
				if arrayForm {
					doc[lk.As] = wire.Array{}
				} else {
					doc[lk.As] = wire.Null{}
				}
			}
		}
	}
	return result
}

// lookupResultDocs routes the result shape by the query's terminal (never
// sniffed from the value alone — mirrors the ts routing: paginate's docs
// array, count/distinct/aggregate are doc-less, get/unique/first a single
// doc, everything else an array of docs).
func lookupResultDocs(q *wire.Query, result wire.JSONValue) []wire.Object {
	if obj, ok := result.(wire.Object); ok {
		if docs, ok := obj["docs"].(wire.Array); ok {
			out := make([]wire.Object, 0, len(docs))
			for _, doc := range docs {
				if m, ok := doc.(wire.Object); ok {
					out = append(out, m)
				}
			}
			return out
		}
	}
	if q.Count || q.Distinct || q.Aggregate != nil {
		return nil
	}
	if q.Get != nil || q.Unique || q.First {
		if m, ok := result.(wire.Object); ok {
			return []wire.Object{m}
		}
		return nil
	}
	if arr, ok := result.(wire.Array); ok {
		out := make([]wire.Object, 0, len(arr))
		for _, doc := range arr {
			if m, ok := doc.(wire.Object); ok {
				out = append(out, m)
			}
		}
		return out
	}
	return nil
}

// collectFieldIDs pushes every id string in value (a bare id string or an id
// array) not already in seen onto ids, preserving first-seen order.
func collectFieldIDs(value wire.JSONValue, ids *[]string, seen map[string]bool) {
	switch t := value.(type) {
	case wire.String:
		if !seen[string(t)] {
			seen[string(t)] = true
			*ids = append(*ids, string(t))
		}
	case wire.Array:
		for _, idv := range t {
			if id, ok := idv.(wire.String); ok && !seen[string(id)] {
				seen[string(id)] = true
				*ids = append(*ids, string(id))
			}
		}
	}
}
