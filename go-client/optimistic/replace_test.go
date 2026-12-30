package optimistic

import (
	"reflect"
	"testing"

	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// A replace keeps the system fields of the cached doc, whatever the step says.
func TestReplaceKeepsSystemFields(t *testing.T) {
	cached := wire.Object{
		"_id": wire.String("a"), "_creationTime": wire.Number("5"),
		"_version": wire.Number("1"), "n": wire.Number("1"),
	}
	txn := wire.Transaction{Steps: []wire.Step{wire.StepReplace{Table: "items", ID: "a", Doc: wire.Object{
		"n": wire.Number("2"), "_id": wire.String("evil"), "_creationTime": wire.Number("9"),
	}}}}
	id := "a"
	get := Project(wire.Query{Table: "items", Get: &id}, cached, txn, 1000).Value
	list := Project(wire.Query{Table: "items"}, wire.Array{cached}, txn, 1000).Value.(wire.Array)
	want := wire.Object{"_id": wire.String("a"), "_creationTime": wire.Number("5"), "n": wire.Number("2")}
	for name, got := range map[string]wire.JSONValue{"get": get, "list": list[0]} {
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %v, want %v", name, got, want)
		}
	}
}

// A step on a doc that an earlier step deleted leaves the point read null.
func TestGetStepsAfterDeleteStayNull(t *testing.T) {
	id := "a"
	for _, step := range []wire.Step{
		wire.StepPatch{Table: "items", ID: "a", Fields: wire.Object{"n": wire.Number("2")}},
		wire.StepReplace{Table: "items", ID: "a", Doc: wire.Object{"n": wire.Number("2")}},
	} {
		txn := wire.Transaction{Steps: []wire.Step{wire.StepDelete{Table: "items", ID: "a"}, step}}
		got := Project(wire.Query{Table: "items", Get: &id}, doc("a", wire.Number("1")), txn, 1000)
		if got.Value != wire.JSONValue(wire.Null{}) {
			t.Errorf("%T: %v", step, got.Value)
		}
	}
}
