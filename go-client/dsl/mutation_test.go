// go-client/dsl/mutation_test.go
package dsl

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// ScheduleExternal marks the step external: the server never executes it —
// an application worker claims and finalizes it via the claim surface.
func TestScheduleExternalCarriesExternal(t *testing.T) {
	txn := NewMutation().ScheduleExternal(wire.WhenAfterMs{Ms: 1000}, NewMutation()).Build()
	b, err := json.Marshal(txn)
	if err != nil {
		t.Fatal(err)
	}
	if !bytesHas(b, `"op":"schedule"`) || !bytesHas(b, `"external":true`) {
		t.Fatalf("scheduleExternal shape: %s", b)
	}

	// The plain Schedule builder must not set external.
	plain, err := json.Marshal(NewMutation().Schedule(wire.WhenAfterMs{Ms: 1000}, NewMutation()).Build())
	if err != nil {
		t.Fatal(err)
	}
	if bytesHas(plain, "external") {
		t.Fatalf("plain schedule must omit external: %s", plain)
	}
}

func TestMutationBuilderChain(t *testing.T) {
	txn := NewMutation().
		Insert("items", wire.Object(map[string]wire.JSONValue{"n": wire.Number("1")})).
		Patch("items", "i1", wire.Object(map[string]wire.JSONValue{"done": wire.Bool(true)})).
		Delete("items", "i2").
		Build()
	b, err := json.Marshal(txn)
	if err != nil {
		t.Fatal(err)
	}
	if !bytesHas(b, `"op":"insert"`) || !bytesHas(b, `"doc":{"n":1}`) {
		t.Fatalf("insert shape: %s", b)
	}
	if !bytesHas(b, `"op":"patch"`) || !bytesHas(b, `"fields":{"done":true}`) {
		t.Fatalf("patch shape: %s", b)
	}
	if !bytesHas(b, `"op":"delete"`) {
		t.Fatalf("delete shape: %s", b)
	}
}

func TestExpectAbsentCarriesTable(t *testing.T) {
	// Pins the final-review I1: the step's table field is required by the
	// server wire shape (core/src/mutation.rs::Step::ExpectAbsent); a dropped
	// table emitted `"table":""` and the server rejected it.
	txn := NewMutation().ExpectAbsent("items", "by_name", wire.String("ghost")).Build()
	blob, err := json.Marshal(txn)
	if err != nil {
		t.Fatal(err)
	}
	// Structural compare (key order is not part of the contract).
	var got, want map[string]any
	if err := json.Unmarshal(blob, &got); err != nil {
		t.Fatal(err)
	}
	wantJSON := `{"steps":[{"op":"expectAbsent","table":"items","index":"by_name","eq":["ghost"]}]}`
	if err := json.Unmarshal([]byte(wantJSON), &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("wire mismatch:\n got %s\nwant %s", blob, wantJSON)
	}
}

func TestInsertIfEmitsExpectNoMatchThenInsert(t *testing.T) {
	txn := NewMutation().MustInsertIf("items", Eq("name", wire.String("a")), map[string]any{"name": "a"}).Build()
	blob, err := json.Marshal(txn)
	if err != nil {
		t.Fatal(err)
	}
	var got, want map[string]any
	if err := json.Unmarshal(blob, &got); err != nil {
		t.Fatal(err)
	}
	wantJSON := `{"steps":[` +
		`{"op":"expectNoMatch","table":"items","filter":{"op":"eq","field":"name","value":"a"}},` +
		`{"op":"insert","table":"items","doc":{"name":"a"}}]}`
	if err := json.Unmarshal([]byte(wantJSON), &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("wire mismatch:\n got %s\nwant %s", blob, wantJSON)
	}
}

func TestExpectNoMatchBuilderAlone(t *testing.T) {
	txn := NewMutation().ExpectNoMatch("items", Eq("name", wire.String("a"))).Build()
	if len(txn.Steps) != 1 {
		t.Fatalf("steps: %d", len(txn.Steps))
	}
	if st, ok := txn.Steps[0].(wire.StepExpectNoMatch); !ok || st.Table != "items" {
		t.Fatalf("step: %#v", txn.Steps[0])
	}
}

// InsertIf returns the encode error instead of panicking; only the Must*
// variant panics (QA-008).
func TestInsertIfReturnsEncodeErrorInsteadOfPanicking(t *testing.T) {
	_, err := NewMutation().InsertIf("items", Eq("name", wire.String("a")),
		map[string]any{"bad": make(chan int)})
	if err == nil {
		t.Fatal("want error for non-encodable doc, got nil")
	}
	if !bytesHas([]byte(err.Error()), "not JSON-encodable") {
		t.Fatalf("error text: %v", err)
	}
}

// Two branches of one base must not share steps, at any backing capacity.
func TestMutationBranchesAreIndependent(t *testing.T) {
	last := func(txn wire.Transaction) string {
		return txn.Steps[len(txn.Steps)-1].(wire.StepDelete).ID
	}
	for n := 1; n <= 8; n++ {
		base := NewMutation()
		for i := 0; i < n; i++ {
			base = base.Delete("t", "base")
		}
		a := base.Delete("t", "A")
		b := base.Delete("t", "B")
		if last(a.Build()) != "A" || last(b.Build()) != "B" {
			t.Fatalf("base of %d steps: a ends %q, b ends %q", n, last(a.Build()), last(b.Build()))
		}
		built := base.Build()
		x := append(built.Steps, wire.StepDelete{Table: "t", ID: "X"})
		y := append(base.Build().Steps, wire.StepDelete{Table: "t", ID: "Y"})
		if x[n].(wire.StepDelete).ID != "X" || y[n].(wire.StepDelete).ID != "Y" {
			t.Fatalf("base of %d steps: appends to Build results overwrote each other", n)
		}
	}
}
