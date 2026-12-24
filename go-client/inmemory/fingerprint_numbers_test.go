package inmemory

import (
	"testing"

	"github.com/paulrobello/par-rt-db/go-client/wire"
)

func TestIdempotencyFingerprintNumbers(t *testing.T) {
	fp := func(n string) string {
		s, err := idempotencyFingerprint(wire.Transaction{Steps: []wire.Step{wire.StepInsert{Table: "t", Doc: wire.Object{"n": wire.Number(n)}}}})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	for _, p := range [][2]string{{"1", "1.0"}, {"1", "1e0"}, {"0", "-0.0"}, {"0", "-0"}, {"100000000000000000000", "1e20"}} {
		if a, b := fp(p[0]), fp(p[1]); a != b {
			t.Errorf("%s vs %s: %s != %s", p[0], p[1], a, b)
		}
	}
	if fp("9007199254740992") == fp("9007199254740992.0") {
		t.Error("2^53 int and float must differ (server)")
	}
}
