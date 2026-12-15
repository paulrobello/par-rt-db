// RT-012 guard tests — the NUL (U+0000) and float4-range vector gates,
// mirroring the six wire-corpus cases (error-nul-*, error-vector-component-
// out-of-range): doc string, doc nested key, filter value, index eq value,
// search text, and a vector component beyond f32::MAX, plus the accept side
// (a component at 3.0e38 is fine).
package inmemory

import (
	"strings"
	"sync"
	"testing"

	"github.com/paulrobello/par-rt-db/go-client/dsl"
	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// nulCorpusSchema mirrors the schema shared by the six RT-012 corpus cases:
// a string field, an optional any field, and an optional 3-dimensional
// vector field, with a btree and a search index on the string.
func nulCorpusSchemaWire() wire.JSONValue {
	return buildSchema(func(b *dsl.SchemaBuilder) {
		b.Table("d", func(t *dsl.TableBuilder) {
			t.Field("s", dsl.Str()).
				Field("e", dsl.Optional(dsl.Any())).
				Field("v", dsl.Optional(dsl.VectorF(3))).
				Index("by_s", "s").
				SearchIndex("fts", "", "s")
		})
	})
}

// nulCorpusSchema is the typed view of nulCorpusSchemaWire.
func nulCorpusSchema(t testingTB) *SchemaDef {
	s, err := parseSchema(nulCorpusSchemaWire())
	if err != nil {
		t.Fatalf("parse nul corpus schema: %v", err)
	}
	return s
}

// nulCorpusStore is newTestStore pushed with nulCorpusSchema.
func nulCorpusStore(t testingTB) *Store {
	var mu sync.Mutex
	counter := int64(1_700_000_000_000)
	s := NewStore().
		WithClock(func() int64 {
			mu.Lock()
			defer mu.Unlock()
			v := counter
			counter++
			return v
		}).
		WithRandom(func() float64 { return 0.0 })
	if err := s.PushSchema(nulCorpusSchemaWire()); err != nil {
		t.Fatalf("push nul corpus schema: %v", err)
	}
	return s
}

// dTable is the nul corpus schema's "d" table (itemsTable expects "items").
func dTable(t testingTB, schema *SchemaDef) *TableDef {
	table, ok := schema.Tables["d"]
	if !ok {
		t.Fatalf("d table missing from schema")
	}
	return table
}

// expectSchemaViolation asserts a SCHEMA_VIOLATION error mentioning NUL.
func expectSchemaViolation(t *testing.T, err error) {
	t.Helper()
	re, ok := err.(*rtdberrors.RtDbError)
	if !ok || re.Code != rtdberrors.CodeSchemaViolation {
		t.Fatalf("want SCHEMA_VIOLATION, got: %v", err)
	}
	if !strings.Contains(re.Message, "NUL") {
		t.Fatalf("message must mention NUL, got: %s", re.Message)
	}
}

// expectBadRequestWithNUL asserts a BAD_REQUEST error mentioning NUL.
func expectBadRequestWithNUL(t *testing.T, err error) {
	t.Helper()
	re, ok := err.(*rtdberrors.RtDbError)
	if !ok || re.Code != rtdberrors.CodeBadRequest {
		t.Fatalf("want BAD_REQUEST, got: %v", err)
	}
	if !strings.Contains(re.Message, "NUL") {
		t.Fatalf("message must mention NUL, got: %s", re.Message)
	}
}

func TestValidateDocRejectsNULInDocString(t *testing.T) {
	table := dTable(t, nulCorpusSchema(t))
	bad := docObj("s", "a\x00b")
	expectSchemaViolation(t, validateDoc(table, bad))
}

func TestValidateDocRejectsNULInNestedKey(t *testing.T) {
	table := dTable(t, nulCorpusSchema(t))
	bad := docObj("s", "ok", "e", docObj("k\x00", int64(1)))
	expectSchemaViolation(t, validateDoc(table, bad))
}

func TestValidateDocRejectsVectorComponentOutOfRange(t *testing.T) {
	table := dTable(t, nulCorpusSchema(t))
	bad := docObj("s", "ok", "v", wire.Array{wire.Number("1"), wire.Number("2"), wire.Number("1e308")})
	err := validateDoc(table, bad)
	re, ok := err.(*rtdberrors.RtDbError)
	if !ok || re.Code != rtdberrors.CodeSchemaViolation {
		t.Fatalf("want SCHEMA_VIOLATION, got: %v", err)
	}
	if !strings.Contains(re.Message, "invalid value") {
		t.Fatalf("message must mention the invalid value, got: %s", re.Message)
	}
}

func TestValidateDocAcceptsVectorAtFloat32Max(t *testing.T) {
	table := dTable(t, nulCorpusSchema(t))
	good := docObj("s", "ok", "v", wire.Array{wire.Number("1"), wire.Number("2"), wire.Number("3.0e38")})
	if err := validateDoc(table, good); err != nil {
		t.Fatalf("3.0e38 component must be accepted: %v", err)
	}
}

func TestFilterValueRejectsNUL(t *testing.T) {
	s := nulCorpusStore(t)
	seedRow(t, s, "d", 100, docObj("s", "ok"))
	_, err := EvalQuery(s, wire.Query{Table: "d", Filter: dsl.Eq("s", wire.String("a\x00"))})
	expectBadRequestWithNUL(t, err)
}

func TestIndexEqValueRejectsNUL(t *testing.T) {
	s := nulCorpusStore(t)
	seedRow(t, s, "d", 100, docObj("s", "ok"))
	_, err := EvalQuery(s, wire.Query{Table: "d", Index: strPtr("by_s"),
		Eq: []wire.JSONValue{wire.String("\x00")}})
	expectBadRequestWithNUL(t, err)
}

func TestSearchQueryTextRejectsNUL(t *testing.T) {
	s := nulCorpusStore(t)
	seedRow(t, s, "d", 100, docObj("s", "ok"))
	_, err := EvalQuery(s, wire.Query{Table: "d", Search: &wire.SearchQuery{
		Index: "fts", Query: "\x00",
	}})
	expectBadRequestWithNUL(t, err)
}
