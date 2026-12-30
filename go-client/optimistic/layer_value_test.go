package optimistic_test

import (
	"context"
	"errors"
	"testing"

	"github.com/paulrobello/par-rt-db/go-client/optimistic"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

type hookApplier struct{ during func() error }

func (h *hookApplier) Mutate(context.Context, wire.Transaction, string) ([]wire.StepResult, error) {
	return nil, h.during()
}

// Value shows the overlay while Apply runs and the last observed value after
// it, so a replayed key (no queryUpdate) leaves no phantom row.
func TestLayerValue(t *testing.T) {
	q := wire.Query{Table: "t"}
	txn := wire.Transaction{Steps: []wire.Step{wire.StepInsert{Table: "t", Doc: wire.Object{}}}}
	applier := &hookApplier{}
	layer := optimistic.New(applier)
	rows := func() int {
		v, ok := layer.Value(q)
		if !ok {
			return -1
		}
		return len(v.(wire.Array))
	}
	if rows() != -1 {
		t.Fatal("an unobserved query has no value")
	}
	layer.Observe(q, wire.Array{})
	refused := errors.New("refused")
	for _, tc := range []struct {
		name    string
		err     error
		observe int
	}{
		{"success", nil, 0},
		{"error", refused, 0},
		{"observe in flight", refused, 2},
		{"observe in flight, success", nil, 3},
	} {
		applier.during = func() error {
			if got := rows(); got < 1 {
				t.Errorf("%s: %d rows in flight", tc.name, got)
			}
			if tc.observe > 0 {
				layer.Observe(q, make(wire.Array, tc.observe))
			}
			return tc.err
		}
		before := rows()
		if _, err := layer.Apply(context.Background(), txn, []wire.Query{q}, ""); !errors.Is(err, tc.err) {
			t.Fatalf("%s: %v", tc.name, err)
		}
		want := before
		if tc.observe > 0 {
			want = tc.observe
		}
		if got := rows(); got != want {
			t.Errorf("%s: %d rows afterwards, want %d", tc.name, got, want)
		}
	}
}
