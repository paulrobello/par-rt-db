package inmemory

import (
	"testing"

	"github.com/paulrobello/par-rt-db/go-client/dsl"
)

// A restrict anywhere below an expired parent keeps the parent and every row
// its cascade reached before it (server reaper.rs).
func TestTTLRestrictedExpiryDeletesNothing(t *testing.T) {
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
		b.Table("zLocks", func(tb *dsl.TableBuilder) {
			tb.Field("parent", dsl.Optional(dsl.IdRefWithOnDelete("parent", dsl.OnDeleteRestrict))).
				Index("by_parent", "parent").
				Field("item", dsl.Optional(dsl.IdRefWithOnDelete("aItems", dsl.OnDeleteRestrict))).
				Index("by_item", "item")
		})
	})); err != nil {
		t.Fatal(err)
	}
	insert := func(table string, kv ...any) string {
		t.Helper()
		id, err := doInsert(c.store, table, c.store.SchemaSnapshot().Tables[table], docObj(kv...))
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	held := insert("parent", "at", 1)
	item := insert("aItems", "parent", held)
	insert("zLocks", "parent", held)
	deep := insert("parent", "at", 2)
	deepItem := insert("aItems", "parent", deep)
	sibling := insert("aItems", "parent", deep)
	insert("zLocks", "item", deepItem)
	control := insert("parent", "at", 3)
	controlItem := insert("aItems", "parent", control)

	if reaped := c.Tick(2000); reaped != 1 {
		t.Fatalf("reaped: %d", reaped)
	}
	for table, ids := range map[string][]string{
		"parent": {held, deep},
		"aItems": {item, deepItem, sibling},
	} {
		for _, id := range ids {
			if c.store.Get(table, id) == nil {
				t.Errorf("%s %s was deleted by a blocked expiry", table, id)
			}
		}
	}
	if c.store.Get("parent", control) != nil || c.store.Get("aItems", controlItem) != nil {
		t.Error("the unblocked expiry survived")
	}
}
