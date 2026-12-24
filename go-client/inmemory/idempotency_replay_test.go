package inmemory

import (
	"context"
	"testing"

	"github.com/paulrobello/par-rt-db/go-client/dsl"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

func replayClient(t *testing.T) *Client {
	t.Helper()
	c := &Client{store: NewStore()}
	schema := dsl.DefineSchema().Table("t", func(b *dsl.TableBuilder) { b.Field("n", dsl.Num()) }).Build()
	if err := c.PushSchema(schema); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestIdempotentReplayIsolatedFromCaller(t *testing.T) {
	c := replayClient(t)
	doc := wire.Object{"n": wire.Number("1")}
	txn := wire.Transaction{Steps: []wire.Step{
		wire.StepInsert{Table: "t", Doc: doc},
		wire.StepInsertMany{Table: "t", Docs: []wire.JSONValue{doc}},
	}}
	first, err := c.Mutate(context.Background(), txn, "k")
	if err != nil {
		t.Fatal(err)
	}
	id, many := *first[0].ID, first[1].IDs[0]
	// edit through the pointer and the slice, on the original and on a replay
	for range 2 {
		*first[0].ID, first[1].IDs[0] = "tampered", "tampered"
		first, err = c.Mutate(context.Background(), txn, "k")
		if err != nil {
			t.Fatal(err)
		}
		if *first[0].ID != id || first[1].IDs[0] != many {
			t.Fatalf("replay returned the caller's edit: %s %s", *first[0].ID, first[1].IDs[0])
		}
	}
}

// An empty idempotency key means no key, as on the server.
func TestEmptyIdempotencyKeyIsNoKey(t *testing.T) {
	c := replayClient(t)
	insert := func(n string) string {
		res, err := c.Mutate(context.Background(), wire.Transaction{Steps: []wire.Step{
			wire.StepInsert{Table: "t", Doc: wire.Object{"n": wire.Number(n)}},
		}}, "")
		if err != nil {
			t.Fatal(err)
		}
		return *res[0].ID
	}
	if a, b, c := insert("1"), insert("1"), insert("2"); a == b || b == c {
		t.Fatalf("empty key was cached: %s %s %s", a, b, c)
	}
}
