// Query evaluator tests — representative ports of rust in_memory/tests/query.rs
// (the exhaustive semantics gate is the wire-corpus runner, Task 28).
package inmemory

import (
	"strings"
	"testing"

	"github.com/paulrobello/par-rt-db/go-client/dsl"
	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

func mustEval(t *testing.T, s *Store, q wire.Query) wire.JSONValue {
	t.Helper()
	v, err := EvalQuery(s, q)
	if err != nil {
		t.Fatalf("eval: %v", err)
	}
	return v
}

func TestQueryCollectOrdersByIndexThenCreation(t *testing.T) {
	s := newTestStore(t)
	seedThreeRows(t, s)
	v := mustEval(t, s, wire.Query{Table: "items"})
	arr, ok := v.(wire.Array)
	if !ok || len(arr) != 3 {
		t.Fatalf("collect: %v", v)
	}
	// No index: the sort falls back to _creationTime then _id — the rows were
	// seeded at 100/200/300, so creation order (n3, n1, n2) differs from the
	// `order` value order and catches a wrong-column sort.
	want := []string{"n3", "n1", "n2"}
	for i, name := range want {
		got, _ := arr[i].(wire.Object)["name"]
		if !jsonEq(got, wire.String(name)) {
			t.Fatalf("row %d: got %v want %s", i, got, name)
		}
	}
	// With the composite index and eq prefix, the unbound `order` field sorts.
	v = mustEval(t, s, wire.Query{Table: "items", Index: strPtr("by_status_and_order"),
		Eq: []wire.JSONValue{wire.String("todo")}})
	arr = v.(wire.Array)
	sorted := []string{"n1", "n2", "n3"}
	for i, name := range sorted {
		got, _ := arr[i].(wire.Object)["name"]
		if !jsonEq(got, wire.String(name)) {
			t.Fatalf("indexed row %d: got %v want %s", i, got, name)
		}
	}
	// System fields are layered on every doc.
	first := arr[0].(wire.Object)
	if _, ok := first["_id"].(wire.String); !ok {
		t.Fatal("_id missing")
	}
	if _, ok := first["_creationTime"].(wire.Number); !ok {
		t.Fatal("_creationTime missing")
	}
	if _, ok := first["_version"].(wire.Number); !ok {
		t.Fatal("_version missing")
	}
}

func TestQueryEqPrefixAndRange(t *testing.T) {
	s := newTestStore(t)
	seedThreeRows(t, s)
	seedRow(t, s, "items", 400, docObj("name", "n9", "status", "done", "order", int64(9)))
	v := mustEval(t, s, wire.Query{Table: "items", Index: strPtr("by_status_and_order"),
		Eq: []wire.JSONValue{wire.String("done")}})
	arr := v.(wire.Array)
	if len(arr) != 1 {
		t.Fatalf("eq prefix: %v", arr)
	}
	// Range on the next index field after the eq prefix.
	v = mustEval(t, s, wire.Query{Table: "items", Index: strPtr("by_status_and_order"),
		Eq: []wire.JSONValue{wire.String("todo")}, Gte: jsonPtr(wire.Number("2"))})
	arr = v.(wire.Array)
	if len(arr) != 2 {
		t.Fatalf("gte range: %v", arr)
	}
	// int64-style decimal strings in an int64 index compare numerically.
	s2 := buildSchema(func(b *dsl.SchemaBuilder) {
		b.Table("nums", func(tb *dsl.TableBuilder) {
			tb.Field("bucket", dsl.Str()).Field("n", dsl.Int64()).Index("by_bucket_n", "bucket", "n")
		})
	})
	if err := NewStore().PushSchema(s2); err != nil {
		t.Fatalf("push int64 schema: %v", err)
	}
	st := NewStore()
	if err := st.PushSchema(s2); err != nil {
		t.Fatalf("push: %v", err)
	}
	seedRow(t, st, "nums", 10, docObj("bucket", "b", "n", "100"))
	seedRow(t, st, "nums", 20, docObj("bucket", "b", "n", "20"))
	seedRow(t, st, "nums", 30, docObj("bucket", "b", "n", "3"))
	v = mustEval(t, st, wire.Query{Table: "nums", Index: strPtr("by_bucket_n"),
		Eq: []wire.JSONValue{wire.String("b")}})
	// Numeric order 3 < 20 < 100, not lexicographic 100 < 20 < 3.
	arr = v.(wire.Array)
	got := []string{}
	for _, d := range arr {
		n, _ := d.(wire.Object)["n"].(wire.String)
		got = append(got, string(n))
	}
	if got[0] != "3" || got[1] != "20" || got[2] != "100" {
		t.Fatalf("int64 numeric order: %v", got)
	}
}

func TestQueryOrderDescAndTake(t *testing.T) {
	s := newTestStore(t)
	seedThreeRows(t, s)
	desc := wire.OrderDesc
	two := 2
	v := mustEval(t, s, wire.Query{Table: "items", Order: &desc, Take: &two})
	arr := v.(wire.Array)
	if len(arr) != 2 {
		t.Fatalf("take: %v", arr)
	}
	// No index: desc is by _creationTime — n2 (seeded last) leads.
	if got, _ := arr[0].(wire.Object)["name"]; !jsonEq(got, wire.String("n2")) {
		t.Fatalf("desc first: %v", got)
	}
}

func TestQueryFilterCombos(t *testing.T) {
	s := newTestStore(t)
	seedThreeRows(t, s)
	f := dsl.And(dsl.Eq("status", wire.String("todo")), dsl.Gt("order", wire.Number("1")))
	v := mustEval(t, s, wire.Query{Table: "items", Filter: f})
	if len(v.(wire.Array)) != 2 {
		t.Fatalf("and filter: %v", v)
	}
	in := dsl.In("order", wire.Number("1"), wire.Number("3"))
	v = mustEval(t, s, wire.Query{Table: "items", Filter: in})
	if len(v.(wire.Array)) != 2 {
		t.Fatalf("in filter: %v", v)
	}
	ne := dsl.Neq("status", wire.String("todo"))
	v = mustEval(t, s, wire.Query{Table: "items", Filter: ne})
	if len(v.(wire.Array)) != 0 {
		t.Fatalf("neq filter: %v", v)
	}
}

func TestQueryRejectsOlderThanInReadFilter(t *testing.T) {
	s := newTestStore(t)
	seedThreeRows(t, s)
	_, err := EvalQuery(s, wire.Query{Table: "items", Filter: dsl.OlderThan("order", 5)})
	re, ok := err.(*rtdberrors.RtDbError)
	if !ok || re.Code != rtdberrors.CodeBadRequest {
		t.Fatalf("got: %v", err)
	}
	if !strings.Contains(re.Message, "olderThan filter is only allowed in patchByQuery/deleteByQuery filters") {
		t.Fatalf("got: %s", re.Message)
	}
}

func TestQueryCountDistinctAggregate(t *testing.T) {
	s := newTestStore(t)
	seedThreeRows(t, s)
	v := mustEval(t, s, wire.Query{Table: "items", Count: true})
	if !jsonEq(v, wire.Number("3")) {
		t.Fatalf("count: %v", v)
	}
	v = mustEval(t, s, wire.Query{Table: "items", Distinct: true, Index: strPtr("by_status_and_order"),
		Eq: []wire.JSONValue{wire.String("todo")}})
	arr := v.(wire.Array)
	if len(arr) != 3 {
		t.Fatalf("distinct: %v", arr)
	}
	// sum over the field after the eq prefix.
	v = mustEval(t, s, wire.Query{Table: "items", Index: strPtr("by_status_and_order"),
		Eq:        []wire.JSONValue{wire.String("todo")},
		Aggregate: &wire.AggregateSpec{Op: wire.AggSum}})
	if !jsonEq(v, wire.Number("6")) {
		t.Fatalf("sum: %v", v)
	}
	// groupBy count: group by status's successor field.
	v = mustEval(t, s, wire.Query{Table: "items", Index: strPtr("by_status_and_order"),
		Eq:        []wire.JSONValue{wire.String("todo")},
		Aggregate: &wire.AggregateSpec{Op: wire.AggCount, GroupBy: wire.GroupByBool(true)}})
	arr = v.(wire.Array)
	if len(arr) != 3 {
		t.Fatalf("groupBy count: %v", arr)
	}
	g0 := arr[0].(wire.Object)
	if !jsonEq(g0["key"], wire.Number("1")) || !jsonEq(g0["value"], wire.Number("1")) {
		t.Fatalf("groupBy row 0: %v", g0)
	}
}

func TestQueryPaginateCursorStability(t *testing.T) {
	s := newTestStore(t)
	seedThreeRows(t, s)
	v := mustEval(t, s, wire.Query{Table: "items", Paginate: &wire.Paginate{NumItems: 2}})
	page1, ok := v.(wire.Object)
	if !ok {
		t.Fatalf("paginate envelope: %v", v)
	}
	docs := page1["docs"].(wire.Array)
	if len(docs) != 2 {
		t.Fatalf("page 1: %v", docs)
	}
	cur, ok := page1["nextCursor"].(wire.String)
	if !ok {
		t.Fatalf("nextCursor missing: %v", page1)
	}
	curStr := string(cur)
	v = mustEval(t, s, wire.Query{Table: "items", Paginate: &wire.Paginate{NumItems: 2, Cursor: &curStr}})
	page2 := v.(wire.Object)
	docs2 := page2["docs"].(wire.Array)
	if len(docs2) != 1 {
		t.Fatalf("page 2: %v", docs2)
	}
	// No overlap between pages.
	if jsonEq(docs[0], docs2[0]) {
		t.Fatal("page 2 repeats page 1 rows")
	}
	if _, has := page2["nextCursor"]; has {
		t.Fatal("final page must not carry nextCursor")
	}
}

func TestQueryUniqueTerminal(t *testing.T) {
	s := newTestStore(t)
	seedThreeRows(t, s)
	_, err := EvalQuery(s, wire.Query{Table: "items", Unique: true})
	re, ok := err.(*rtdberrors.RtDbError)
	if !ok || re.Code != rtdberrors.CodePreconditionFailed {
		t.Fatalf("got: %v", err)
	}
	seedRow(t, s, "items", 500, docObj("name", "solo", "status", "done", "order", int64(1)))
	f := dsl.Eq("status", wire.String("done"))
	v := mustEval(t, s, wire.Query{Table: "items", Unique: true, Filter: f})
	obj := v.(wire.Object)
	if !jsonEq(obj["name"], wire.String("solo")) {
		t.Fatalf("unique: %v", obj)
	}
}

func TestQueryTerminalExclusivity(t *testing.T) {
	s := newTestStore(t)
	seedThreeRows(t, s)
	// count + distinct at once → BAD_REQUEST (terminal clique).
	_, err := EvalQuery(s, wire.Query{Table: "items", Count: true, Distinct: true})
	re, ok := err.(*rtdberrors.RtDbError)
	if !ok || re.Code != rtdberrors.CodeBadRequest {
		t.Fatalf("count+distinct: %v", err)
	}
	// order + unique → its own forbid rule.
	desc := wire.OrderDesc
	_, err = EvalQuery(s, wire.Query{Table: "items", Unique: true, Order: &desc})
	re, ok = err.(*rtdberrors.RtDbError)
	if !ok || re.Code != rtdberrors.CodeBadRequest {
		t.Fatalf("order+unique: %v", err)
	}
	// get + index → forbidden pair.
	id := "0123456789abcdef0123456789abcdef"
	_, err = EvalQuery(s, wire.Query{Table: "items", Get: &id, Index: strPtr("by_name")})
	re, ok = err.(*rtdberrors.RtDbError)
	if !ok || re.Code != rtdberrors.CodeBadRequest {
		t.Fatalf("get+index: %v", err)
	}
}

func TestQueryProjection(t *testing.T) {
	s := newTestStore(t)
	seedThreeRows(t, s)
	v := mustEval(t, s, wire.Query{Table: "items", Fields: []string{"name"}})
	arr := v.(wire.Array)
	row := arr[0].(wire.Object)
	if _, has := row["status"]; has {
		t.Fatalf("unlisted user field survived: %v", row)
	}
	if _, has := row["name"]; !has {
		t.Fatal("listed field dropped")
	}
	if _, has := row["_id"]; !has {
		t.Fatal("system field dropped")
	}
	_, err := EvalQuery(s, wire.Query{Table: "items", Fields: []string{"ghost"}})
	re, ok := err.(*rtdberrors.RtDbError)
	if !ok || re.Code != rtdberrors.CodeBadRequest {
		t.Fatalf("unknown projection: %v", err)
	}
}

func TestQueryUnknownTableAndEqErrors(t *testing.T) {
	s := newTestStore(t)
	_, err := EvalQuery(s, wire.Query{Table: "ghost"})
	re, ok := err.(*rtdberrors.RtDbError)
	if !ok || re.Code != rtdberrors.CodeNotFound {
		t.Fatalf("unknown table: %v", err)
	}
	// eq without an index.
	_, err = EvalQuery(s, wire.Query{Table: "items", Eq: []wire.JSONValue{wire.String("x")}})
	re, ok = err.(*rtdberrors.RtDbError)
	if !ok || re.Code != rtdberrors.CodeBadRequest {
		t.Fatalf("eq w/o index: %v", err)
	}
	// eq arity overrun.
	_, err = EvalQuery(s, wire.Query{Table: "items", Index: strPtr("by_name"),
		Eq: []wire.JSONValue{wire.String("a"), wire.String("b")}})
	re, ok = err.(*rtdberrors.RtDbError)
	if !ok || re.Code != rtdberrors.CodeBadRequest {
		t.Fatalf("eq arity: %v", err)
	}
}

func strPtr(s string) *string                  { return &s }
func jsonPtr(v wire.JSONValue) *wire.JSONValue { return &v }

// int64 aggregates project the exact decimal string (the int64 wire
// convention), past 2^53 — and past u64 — where the old JSON-number path
// was f64-rounded.
func TestQueryInt64AggregateExactStrings(t *testing.T) {
	s := buildSchema(func(b *dsl.SchemaBuilder) {
		b.Table("nums", func(tb *dsl.TableBuilder) {
			tb.Field("bucket", dsl.Str()).Field("n", dsl.Int64()).Index("by_bucket_n", "bucket", "n")
		})
	})
	st := NewStore()
	if err := st.PushSchema(s); err != nil {
		t.Fatalf("push: %v", err)
	}
	agg := func(op wire.AggregateOp) wire.JSONValue {
		return mustEval(t, st, wire.Query{Table: "nums", Index: strPtr("by_bucket_n"),
			Eq:        []wire.JSONValue{wire.String("b")},
			Aggregate: &wire.AggregateSpec{Op: op}})
	}

	seedRow(t, st, "nums", 10, docObj("bucket", "b", "n", "3"))
	seedRow(t, st, "nums", 20, docObj("bucket", "b", "n", "20"))
	seedRow(t, st, "nums", 30, docObj("bucket", "b", "n", "100"))

	if got := agg(wire.AggSum); got != wire.String("123") {
		t.Fatalf("int64 sum: %v", got)
	}
	if got := agg(wire.AggMin); got != wire.String("3") {
		t.Fatalf("int64 min: %v", got)
	}
	if got := agg(wire.AggMax); got != wire.String("100") {
		t.Fatalf("int64 max: %v", got)
	}
}

func TestQueryInt64AggregateSumPast2p53AndU64(t *testing.T) {
	s := buildSchema(func(b *dsl.SchemaBuilder) {
		b.Table("nums", func(tb *dsl.TableBuilder) {
			tb.Field("bucket", dsl.Str()).Field("n", dsl.Int64()).Index("by_bucket_n", "bucket", "n")
		})
	})
	st := NewStore()
	if err := st.PushSchema(s); err != nil {
		t.Fatalf("push: %v", err)
	}
	sum := func() wire.JSONValue {
		return mustEval(t, st, wire.Query{Table: "nums", Index: strPtr("by_bucket_n"),
			Eq:        []wire.JSONValue{wire.String("b")},
			Aggregate: &wire.AggregateSpec{Op: wire.AggSum}})
	}

	// 2^53+1 and 2: sum = 9007199254740995 — odd and past 2^53, not
	// representable as a float64 integer.
	seedRow(t, st, "nums", 10, docObj("bucket", "b", "n", "9007199254740993"))
	seedRow(t, st, "nums", 20, docObj("bucket", "b", "n", "2"))
	if got := sum(); got != wire.String("9007199254740995") {
		t.Fatalf("int64 sum past 2^53: %v", got)
	}

	// Three i64-max rows: sum = 27670116110564327421 — past u64, where the
	// server's old JSON-number path returned an f64.
	st2 := NewStore()
	if err := st2.PushSchema(s); err != nil {
		t.Fatalf("push: %v", err)
	}
	seedRow(t, st2, "nums", 10, docObj("bucket", "b", "n", "9223372036854775807"))
	seedRow(t, st2, "nums", 20, docObj("bucket", "b", "n", "9223372036854775807"))
	seedRow(t, st2, "nums", 30, docObj("bucket", "b", "n", "9223372036854775807"))
	if got := mustEval(t, st2, wire.Query{Table: "nums", Index: strPtr("by_bucket_n"),
		Eq:        []wire.JSONValue{wire.String("b")},
		Aggregate: &wire.AggregateSpec{Op: wire.AggSum}}); got != wire.String("27670116110564327421") {
		t.Fatalf("int64 sum past u64: %v", got)
	}
}

// ---- RT-014: distinct int64 decimal-string convention + aggregate overflow
//
// Distinct over an int64 index returns decimal strings, ordered as numbers; a
// number-field sum/avg whose double result overflows is
// the server's Postgres 22003 mapping — BadRequest "value out of range".

// TestQueryDistinctInt64DecimalStringConvention mirrors corpus
// `distinct-int64-string-convention`: distinct over an int64 index returns
// decimal strings, ordered as numbers. The 3/20 pair separates that from
// string order.
func TestQueryDistinctInt64DecimalStringConvention(t *testing.T) {
	s := NewStore()
	if err := s.PushSchema(buildSchema(func(b *dsl.SchemaBuilder) {
		b.Table("nums", func(tb *dsl.TableBuilder) {
			tb.Field("bucket", dsl.Str()).Field("n", dsl.Int64()).Index("by_bucket_n", "bucket", "n")
		})
	})); err != nil {
		t.Fatalf("push: %v", err)
	}
	seedRow(t, s, "nums", 10, docObj("bucket", "b", "n", "1"))
	seedRow(t, s, "nums", 20, docObj("bucket", "b", "n", "9223372036854775807"))
	seedRow(t, s, "nums", 30, docObj("bucket", "b", "n", "1"))
	seedRow(t, s, "nums", 40, docObj("bucket", "b", "n", "3"))
	seedRow(t, s, "nums", 50, docObj("bucket", "b", "n", "20"))
	seedRow(t, s, "nums", 60, docObj("bucket", "b", "n", "9007199254740993"))

	v := mustEval(t, s, wire.Query{Table: "nums", Index: strPtr("by_bucket_n"),
		Eq:       []wire.JSONValue{wire.String("b")},
		Distinct: true})
	want := wire.Array{
		wire.String("1"), wire.String("3"), wire.String("20"),
		wire.String("9007199254740993"), wire.String("9223372036854775807"),
	}
	if !jsonEq(v, want) {
		t.Fatalf("distinct int64: got %v want %v", v, want)
	}
}

// TestQueryDistinctNumberStaysNumbers is the positive guard: distinct over a
// NUMBER (not int64) index still returns bare numbers.
func TestQueryDistinctNumberStaysNumbers(t *testing.T) {
	s := newTestStore(t)
	seedThreeRows(t, s)
	v := mustEval(t, s, wire.Query{Table: "items", Index: strPtr("by_status_and_order"),
		Eq:       []wire.JSONValue{wire.String("todo")},
		Distinct: true})
	want := wire.Array{wire.Number("1"), wire.Number("2"), wire.Number("3")}
	if !jsonEq(v, want) {
		t.Fatalf("distinct number: got %v want %v", v, want)
	}
}

// TestQueryAggregateNumberOverflowOutOfRange mirrors corpus
// `error-aggregate-avg-number-overflow`: a number-field sum/avg whose
// mathematical result is not a finite double is the server's Postgres 22003
// mapping — BadRequest "value out of range". max/min unaffected.
func TestQueryAggregateNumberOverflowOutOfRange(t *testing.T) {
	s := newTestStore(t)
	seedRow(t, s, "items", 10, docObj("name", "n", "status", "todo", "order", 1e300))
	seedRow(t, s, "items", 20, docObj("name", "n", "status", "todo", "order", 1e308))
	seedRow(t, s, "items", 30, docObj("name", "n", "status", "todo", "order", 1e308))

	for _, op := range []wire.AggregateOp{wire.AggSum, wire.AggAvg} {
		_, err := EvalQuery(s, wire.Query{Table: "items", Index: strPtr("by_status_and_order"),
			Eq:        []wire.JSONValue{wire.String("todo")},
			Aggregate: &wire.AggregateSpec{Op: op}})
		re, ok := err.(*rtdberrors.RtDbError)
		if !ok || re.Code != rtdberrors.CodeBadRequest {
			t.Fatalf("op %s: got %v", op, err)
		}
		if !strings.Contains(re.Message, "out of range") {
			t.Fatalf("op %s: got %s", op, re.Message)
		}
	}

	// max/min are unaffected — the largest value is finite.
	v := mustEval(t, s, wire.Query{Table: "items", Index: strPtr("by_status_and_order"),
		Eq:        []wire.JSONValue{wire.String("todo")},
		Aggregate: &wire.AggregateSpec{Op: wire.AggMax}})
	if !jsonEq(v, wire.Number(floatToJSONText(1e308))) {
		t.Fatalf("max over overflow rows: %v", v)
	}
}

// RT-105: grouped keys over an int64 index column are decimal STRINGS on the
// wire (the server projects the group column through ::text), in both the
// legacy {key,value} and wire-v2 {keys,values} shapes — even when the stored
// docs spell the value as an integral JSON number (42 and "42" group together).
func TestAggregateInt64GroupKeysAreDecimalStrings(t *testing.T) {
	s := NewStore().
		WithClock(func() int64 { return 1_700_000_000_000 }).
		WithRandom(func() float64 { return 0 })
	if err := s.PushSchema(buildSchema(func(b *dsl.SchemaBuilder) {
		b.Table("items", func(t *dsl.TableBuilder) {
			t.Field("s", dsl.Int64()).Field("v", dsl.Num()).Index("by_s_v", "s", "v")
		})
	})); err != nil {
		t.Fatal(err)
	}
	seedRow(t, s, "items", 100, docObj("s", int64(2), "v", int64(3)))
	seedRow(t, s, "items", 200, docObj("s", int64(10), "v", int64(4)))
	seedRow(t, s, "items", 300, docObj("s", int64(2), "v", int64(5)))

	// Legacy shape: group by s (the index head), sum v.
	v := mustEval(t, s, wire.Query{Table: "items", Index: strPtr("by_s_v"),
		Aggregate: &wire.AggregateSpec{Op: wire.AggSum, GroupBy: wire.GroupByBool(true)}})
	arr := v.(wire.Array)
	if len(arr) != 2 {
		t.Fatalf("group rows: %v", arr)
	}
	g0 := arr[0].(wire.Object)
	if key, ok := g0["key"].(wire.String); !ok || key != "2" {
		t.Fatalf("int64 group key must be the decimal string \"2\", got %#v", g0["key"])
	}
	// Wire-v2 shape: explicit groupBy fields normalize the same way.
	v = mustEval(t, s, wire.Query{Table: "items", Index: strPtr("by_s_v"),
		Aggregate: &wire.AggregateSpec{
			Aggregates: map[string]wire.AggregateOp{"n": wire.AggCount},
			GroupBy:    wire.GroupByFields{"s"},
		}})
	arr = v.(wire.Array)
	if len(arr) != 2 {
		t.Fatalf("wire-v2 group rows: %v", arr)
	}
	keys := arr[0].(wire.Object)["keys"].(wire.Array)
	if _, ok := keys[0].(wire.String); !ok {
		t.Fatalf("wire-v2 int64 group key must be a decimal string: %v", arr[0])
	}
}

func TestFilterHoldsAtMost60000ValuesInTotal(t *testing.T) {
	table := &TableDef{Fields: map[string]FieldType{"n": {Kind: "number"}}}
	values := make([]wire.JSONValue, 1000)
	for i := range values {
		values[i] = wire.Number("1")
	}
	exprs := make([]wire.FilterExpr, 60)
	for i := range exprs {
		exprs[i] = wire.FilterIn{Field: "n", Values: values}
	}
	atCap := wire.FilterOr{Exprs: exprs}
	if err := validateFilterExpr(atCap, table); err != nil {
		t.Fatalf("at the cap: %v", err)
	}
	over := wire.FilterOr{Exprs: []wire.FilterExpr{atCap, wire.FilterEq{Field: "n", Value: wire.Number("1")}}}
	err := validateFilterExpr(over, table)
	if err == nil || !strings.Contains(err.Error(), "filter: at most 60000 values in total") {
		t.Fatalf("over the cap: %v", err)
	}
}

// An int64 field's two spellings, 42 and "42", make one group. Inserts refuse
// the number spelling, so the rows are built directly.
func TestAggregateGroupedKeysInt64ByValue(t *testing.T) {
	ap := &aggregatePlan{groupFields: []string{"n"}, groupPgs: []PgType{PgInt64}, ops: []aggregateOpAlias{{alias: "count", op: wire.AggCount}}}
	rows := []*StoredRow{
		{Doc: wire.Object{"n": wire.Number("42")}},
		{Doc: wire.Object{"n": wire.String("42")}},
	}
	got, err := aggregateGrouped(ap, rows, func(group []*StoredRow, _ wire.AggregateOp) (wire.JSONValue, error) {
		return wire.Number(formatI64(int64(len(group)))), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := `[{"keys":["42"],"values":{"count":2}}]`
	if canonical(got) != want {
		t.Fatalf("got %s, want %s", canonical(got), want)
	}
}
