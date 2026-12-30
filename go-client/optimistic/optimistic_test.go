// go-client/optimistic/optimistic_test.go
package optimistic

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/paulrobello/par-rt-db/go-client/wire"
)

func doc(id string, n wire.JSONValue) wire.Object {
	return wire.Object(map[string]wire.JSONValue{"_id": wire.String(id), "n": n})
}

func TestInsertOverlaysCachedArray(t *testing.T) {
	q := wire.Query{Table: "items"}
	cached := wire.Array{doc("a", wire.Number("1"))}
	txn := wire.Transaction{Steps: []wire.Step{
		wire.StepInsert{Table: "items", Doc: wire.Object(map[string]wire.JSONValue{"n": wire.Number("2")})},
	}}
	proj := Project(q, cached, txn, 1000)
	if proj.Kind != ProjectionOverlaid {
		t.Fatalf("kind %v", proj.Kind)
	}
	arr := proj.Value.(wire.Array)
	if len(arr) != 2 {
		t.Fatalf("len %d", len(arr))
	}
	newDoc := arr[1].(wire.Object)
	id, _ := newDoc["_id"].(wire.String)
	if id == "" || id == "a" {
		t.Fatalf("synthetic id missing: %v", newDoc["_id"])
	}
	if _, ok := newDoc["_creationTime"].(wire.Number); !ok {
		t.Fatalf("_creationTime missing: %v", newDoc)
	}
}

func TestDeleteRemovesAndFailedApplierRollsBack(t *testing.T) {
	q := wire.Query{Table: "items"}
	cached := wire.Array{doc("a", wire.Number("1")), doc("b", wire.Number("2"))}
	txn := wire.Transaction{Steps: []wire.Step{
		wire.StepDelete{Table: "items", ID: "b"},
	}}
	proj := Project(q, cached, txn, 1000)
	arr := proj.Value.(wire.Array)
	if len(arr) != 1 {
		t.Fatalf("projected len %d", len(arr))
	}
	// Layer: applier error must roll the cache back
	boom := errors.New("boom")
	layer := New(failingApplier{err: boom})
	layer.Observe(q, cached)
	_, err := layer.Apply(context.Background(), txn, []wire.Query{q}, "")
	if !errors.Is(err, boom) {
		t.Fatalf("apply err %v", err)
	}
	layer.mu.Lock()
	got := layer.cache[mustKey(t, q)]
	layer.mu.Unlock()
	arr2 := got.(wire.Array)
	if len(arr2) != 2 {
		t.Fatalf("rollback lost rows: %d", len(arr2))
	}
}

func TestNonArrayQuerySkips(t *testing.T) {
	q := wire.Query{Table: "items", Count: true}
	cached := wire.Number("5")
	txn := wire.Transaction{Steps: []wire.Step{
		wire.StepInsert{Table: "items", Doc: wire.Object(map[string]wire.JSONValue{})},
	}}
	if proj := Project(q, cached, txn, 1000); proj.Kind != ProjectionSkip {
		t.Fatalf("count query must skip, got %v", proj.Kind)
	}
}

func TestAggregateQuerySkips(t *testing.T) {
	q := wire.Query{Table: "items", Aggregate: &wire.AggregateSpec{
		Aggregates: map[string]wire.AggregateOp{"total": wire.AggSum, "n": wire.AggCount},
		GroupBy:    wire.GroupByFields{"status"},
	}}
	cached := wire.Array{}
	txn := wire.Transaction{Steps: []wire.Step{
		wire.StepInsert{Table: "items", Doc: wire.Object(map[string]wire.JSONValue{"status": wire.String("todo")})},
	}}
	if proj := Project(q, cached, txn, 1000); proj.Kind != ProjectionSkip {
		t.Fatalf("aggregate query must skip, got %v", proj.Kind)
	}
}

type failingApplier struct{ err error }

func (f failingApplier) Mutate(ctx context.Context, txn wire.Transaction, idem string) ([]wire.StepResult, error) {
	return nil, f.err
}

func mustKey(t *testing.T, q wire.Query) string {
	t.Helper()
	k, err := canonicalKey(q)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestExpectNoMatchHasNoDataEffect(t *testing.T) {
	q := wire.Query{Table: "items"}
	cached := wire.Array{doc("a", wire.Number("1"))}
	txn := wire.Transaction{Steps: []wire.Step{
		wire.StepExpectNoMatch{Table: "items", Filter: wire.FilterEq{Field: "n", Value: wire.Number("9")}},
		wire.StepDelete{Table: "items", ID: "a"},
	}}
	proj := Project(q, cached, txn, 1000)
	if proj.Kind != ProjectionOverlaid {
		t.Fatalf("expectNoMatch must not force a skip: kind %v", proj.Kind)
	}
	if arr := proj.Value.(wire.Array); len(arr) != 0 {
		t.Fatalf("delete should still apply: %v", arr)
	}
	// Alone, it leaves the cached array untouched.
	only := wire.Transaction{Steps: []wire.Step{
		wire.StepExpectNoMatch{Table: "items", Filter: wire.FilterEq{Field: "n", Value: wire.Number("9")}},
	}}
	got := Project(q, cached, only, 1000)
	if got.Kind != ProjectionOverlaid || len(got.Value.(wire.Array)) != 1 {
		t.Fatalf("unexpected projection: %+v", got)
	}
}

// The same table of declined shapes runs in all six clients.
func TestDeclinedQueryShapes(t *testing.T) {
	const lookups = `[{"field":"owner","table":"users","as":"ownerDoc"}]`
	txns := []wire.Transaction{
		{Steps: []wire.Step{wire.StepDelete{Table: "items", ID: "a"}}},
		{Steps: []wire.Step{wire.StepInsert{Table: "items", Doc: wire.Object{}}}},
	}
	for _, shape := range []string{
		`{"table":"items","fields":["n"]}`,
		`{"table":"items","get":"a","fields":["n"]}`,
		`{"table":"items","lookups":` + lookups + `}`,
		`{"table":"items","get":"a","lookups":` + lookups + `}`,
		`{"table":"items","index":"i","distinct":true}`,
		`{"table":"items","search":{"index":"s","query":"q"}}`,
		`{"table":"items","vectorSearch":{"index":"v","vector":[1],"limit":5}}`,
		`{"table":"items","hybridSearch":{"query":"q","vector":[1],"limit":5}}`,
	} {
		var query wire.Query
		if err := json.Unmarshal([]byte(shape), &query); err != nil {
			t.Fatalf("%s: %v", shape, err)
		}
		var last wire.JSONValue = wire.Array{wire.Object{"_id": wire.String("a")}}
		if query.Get != nil {
			last = wire.Object{"_id": wire.String("a")}
		}
		for _, txn := range txns {
			if Project(query, last, txn, 99).Kind != ProjectionSkip {
				t.Errorf("must decline %s", shape)
			}
		}
	}
}
