package inmemory

import (
	"testing"

	"github.com/paulrobello/par-rt-db/go-client/dsl"
)

// An over-budget cascade keeps what it removed and converges over several ticks.
func TestTTLOversizeExpiryConverges(t *testing.T) {
	var clock int64 = 1000
	c := New(Options{Now: func() int64 { clock++; return clock }})
	if err := c.PushSchema(buildSchema(func(b *dsl.SchemaBuilder) {
		b.Table("parent", func(tb *dsl.TableBuilder) {
			tb.Field("at", dsl.Num()).Index("by_at", "at").TTL("at", nil)
		})
		b.Table("aItems", func(tb *dsl.TableBuilder) {
			tb.Field("parent", dsl.IdRefWithOnDelete("parent", dsl.OnDeleteCascade)).
				Index("by_parent", "parent")
		})
	})); err != nil {
		t.Fatal(err)
	}
	tables := c.store.SchemaSnapshot().Tables
	parent, err := doInsert(c.store, "parent", tables["parent"], docObj("at", 1))
	if err != nil {
		t.Fatal(err)
	}
	for range maxCascadeRows + 5 {
		if _, err := doInsert(c.store, "aItems", tables["aItems"], docObj("parent", parent)); err != nil {
			t.Fatal(err)
		}
	}
	total := len(c.store.docs)
	if reaped := c.Tick(20000); reaped != 0 {
		t.Fatalf("reaped: %d", reaped)
	}
	if len(c.store.docs) >= total || c.store.Get("parent", parent) == nil {
		t.Fatalf("after one tick: %d rows of %d", len(c.store.docs), total)
	}
	if reaped := c.Tick(20001); reaped != 1 || len(c.store.docs) != 0 {
		t.Fatalf("after two ticks: reaped %d, %d rows", reaped, len(c.store.docs))
	}
}
