package inmemory

import (
	"errors"
	"math"
	"testing"

	"github.com/paulrobello/par-rt-db/go-client/dsl"
	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"github.com/paulrobello/par-rt-db/go-client/wire"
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

// The default on an int64 ttl field is a decimal string and saturates.
func TestTTLInt64DefaultIsASaturatingString(t *testing.T) {
	c := New(Options{Now: func() int64 { return 1000 }})
	max := int64(math.MaxInt64)
	if err := c.PushSchema(buildSchema(func(b *dsl.SchemaBuilder) {
		b.Table("s", func(tb *dsl.TableBuilder) {
			tb.Field("at", dsl.Int64()).Index("by_at", "at").TTL("at", &max)
		})
	})); err != nil {
		t.Fatal(err)
	}
	id, err := doInsert(c.store, "s", c.store.SchemaSnapshot().Tables["s"], docObj())
	if err != nil {
		t.Fatal(err)
	}
	if got := c.store.Get("s", id)["at"]; got != wire.String("9223372036854775807") {
		t.Fatalf("at: %#v", got)
	}
}

// softDelete cannot be dropped while a deleted row is held.
func TestPushRefusesToRevealDeletedRows(t *testing.T) {
	schema := func(soft bool) wire.JSONValue {
		return buildSchema(func(b *dsl.SchemaBuilder) {
			b.Table("s", func(tb *dsl.TableBuilder) {
				tb.Field("n", dsl.Num())
				if soft {
					tb.SoftDelete()
				}
			})
		})
	}
	c := New(Options{})
	if err := c.PushSchema(schema(true)); err != nil {
		t.Fatal(err)
	}
	id, err := doInsert(c.store, "s", c.store.SchemaSnapshot().Tables["s"], docObj("n", 1))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.PushSchema(schema(false)); err != nil {
		t.Fatalf("no deleted rows: %v", err)
	}
	if err := c.PushSchema(schema(true)); err != nil {
		t.Fatal(err)
	}
	deletedAt := int64(1)
	c.store.docs[rowKey{"s", id}].DeletedAt = &deletedAt
	var rtErr *rtdberrors.RtDbError
	if err := c.PushSchema(schema(false)); !errors.As(err, &rtErr) || rtErr.Code != rtdberrors.CodeSchemaViolation {
		t.Fatalf("want SCHEMA_VIOLATION, got %v", err)
	}
}
