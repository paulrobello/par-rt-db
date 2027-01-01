package inmemory

import (
	"fmt"
	"strconv"
	"testing"

	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// wideTableSchema builds a table of `indexed` string fields f0.. covered by
// non-unique btree indexes of at most 31 fields, plus the vector field v, the
// extra indexes and soft delete as given.
func wideTableSchema(t *testing.T, indexed int, softDelete bool, extra ...wire.Object) *SchemaDef {
	t.Helper()
	fields := wire.Object{"v": wire.Object{"type": wire.String("vector"), "dimensions": wire.Number("2")}}
	var indexes wire.Array
	for start, i := 0, 0; start < indexed; start, i = start+31, i+1 {
		var chunk wire.Array
		for f := start; f < indexed && f < start+31; f++ {
			name := wire.String(fmt.Sprintf("f%d", f))
			fields[string(name)] = wire.Object{"type": wire.String("string")}
			chunk = append(chunk, name)
		}
		indexes = append(indexes, wire.Object{"name": wire.String(fmt.Sprintf("by%d", i)), "fields": chunk})
	}
	for _, e := range extra {
		indexes = append(indexes, e)
	}
	table := wire.Object{"fields": fields, "indexes": indexes}
	if softDelete {
		table["softDelete"] = wire.Bool(true)
	}
	return parseSchemaOrDie(t, wire.Object{"tables": wire.Object{"t": table}})
}

// Postgres refuses a table past 1600 columns at CREATE TABLE, so the push
// refuses the schema first: the four fixed columns, one per indexed field, one
// generated column per search or vector index, and deleted_at under soft delete.
func TestTableColumnLimit(t *testing.T) {
	atLimit := func(indexed int, softDelete bool) {
		t.Helper()
		if err := validateSchema(wideTableSchema(t, indexed, softDelete)); err != nil {
			t.Fatalf("a table of 1600 columns was refused: %v", err)
		}
	}
	over := func(indexed int, softDelete bool, extra wire.Object, columns int) {
		t.Helper()
		var extras []wire.Object
		if extra != nil {
			extras = append(extras, extra)
		}
		err := validateSchema(wideTableSchema(t, indexed, softDelete, extras...))
		re, ok := err.(*rtdberrors.RtDbError)
		want := "table 't': at most 1600 columns (counted " + strconv.Itoa(columns) + ")"
		if !ok || re.Code != rtdberrors.CodeSchemaViolation || re.Message != want {
			t.Fatalf("got %v, want %v", err, want)
		}
	}
	search := wire.Object{"name": wire.String("s"), "fields": wire.Array{wire.String("f0")}, "search": wire.Bool(true)}
	vector := wire.Object{"name": wire.String("by_v"), "fields": wire.Array{wire.String("v")}, "vector": wire.Object{"dimensions": wire.Number("2")}}
	// 4 fixed + 1596 indexed = 1600: the widest table Postgres takes.
	atLimit(1596, false)
	over(1597, false, nil, 1601)
	// deleted_at is a column too.
	atLimit(1595, true)
	over(1596, true, nil, 1601)
	// Each search index's tsvector column and each vector index's column count.
	over(1596, false, search, 1601)
	over(1596, false, vector, 1601)
}
