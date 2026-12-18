// RT-052 canonical int64 spellings and RT-066 unknown keys on scalar field
// types — the Go mirror of the server and TypeScript rules.
package inmemory

import (
	"strings"
	"testing"

	"github.com/paulrobello/par-rt-db/go-client/admin"
	"github.com/paulrobello/par-rt-db/go-client/dsl"
	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

func TestCanonicalInt64Spellings(t *testing.T) {
	accepted := []string{"0", "5", "-5", "9223372036854775807", "-9223372036854775808"}
	for _, s := range accepted {
		if !isInt64String(wire.String(s)) {
			t.Errorf("%q must be accepted", s)
		}
		if v, ok := parseCanonicalI64(s); !ok || formatI64(v) != s {
			t.Errorf("%q must round-trip, got %d %v", s, v, ok)
		}
	}
	rejected := []string{
		"", "-", "+", "+5", "+0", "005", "00", "-0", "-00", "-05", " 5", "5 ", "5.0", "0x5",
		"9223372036854775808", "-9223372036854775809", "abc",
	}
	for _, s := range rejected {
		if isInt64String(wire.String(s)) {
			t.Errorf("%q must be rejected", s)
		}
	}
	if isInt64String(wire.Number("5")) {
		t.Error("a JSON number is not an int64 string")
	}
}

func TestInsertRejectsNonCanonicalInt64(t *testing.T) {
	s := migrateStore(t)
	table := s.SchemaSnapshot().Tables["items"]
	for _, bad := range []string{"+5", "005", "-0", " 5"} {
		err := validateDoc(table, docObj("name", "a", "n", bad))
		re, ok := err.(*rtdberrors.RtDbError)
		if !ok || re.Code != rtdberrors.CodeSchemaViolation {
			t.Errorf("%q: want SCHEMA_VIOLATION, got %v", bad, err)
		}
	}
	for _, good := range []string{"0", "-5", "9223372036854775807"} {
		if err := validateDoc(table, docObj("name", "a", "n", good)); err != nil {
			t.Errorf("%q: %v", good, err)
		}
	}
}

func TestCastToInt64RejectsNonCanonicalString(t *testing.T) {
	for _, bad := range []string{"+5", "007"} {
		s2 := NewStore()
		if err := s2.PushSchema(buildSchema(func(b *dsl.SchemaBuilder) {
			b.Table("items", func(tb *dsl.TableBuilder) {
				tb.Field("n", dsl.Str())
			})
		})); err != nil {
			t.Fatalf("push: %v", err)
		}
		doInsert(s2, "items", s2.SchemaSnapshot().Tables["items"], docObj("n", bad))
		_, err := ApplyMigration(s2, []admin.Directive{admin.DirectiveChangeType{
			Table: "items", Field: "n", Cast: wire.CastToInt64,
			To: docObj("type", "int64"),
		}}, false)
		if err == nil {
			t.Errorf("%q: toInt64 must not coerce a non-canonical spelling", bad)
		}
	}
}

var scalarTags = []string{"string", "number", "boolean", "null", "int64", "bytes", "any"}

func TestScalarFieldTypeRejectsExtraKey(t *testing.T) {
	for _, tag := range scalarTags {
		_, err := parseFieldType(docObj("type", tag, "optional", true))
		re, ok := err.(*rtdberrors.RtDbError)
		if !ok || re.Code != rtdberrors.CodeBadRequest || !strings.Contains(re.Message, "optional") {
			t.Errorf("%s: want BAD_REQUEST naming the key, got %v", tag, err)
		}
		if _, err := parseFieldType(docObj("type", tag)); err != nil {
			t.Errorf("%s: bare scalar must parse: %v", tag, err)
		}
	}
}

func TestScalarUnknownKeyRecursesIntoCompoundShapes(t *testing.T) {
	bad := docObj("type", "int64", "optional", true)
	shapes := map[string]wire.Object{
		"optional": docObj("type", "optional", "inner", bad),
		"array":    docObj("type", "array", "element", bad),
		"record":   docObj("type", "record", "value", bad),
		"union":    docObj("type", "union", "variants", wire.Array{docObj("type", "string"), bad}),
		"object":   docObj("type", "object", "fields", docObj("x", bad)),
	}
	for name, ty := range shapes {
		_, err := parseFieldType(ty)
		re, ok := err.(*rtdberrors.RtDbError)
		if !ok || re.Code != rtdberrors.CodeBadRequest {
			t.Errorf("%s: want BAD_REQUEST, got %v", name, err)
		}
	}
}

func TestCompoundShapesKeepTheirOwnKeys(t *testing.T) {
	good := []wire.Object{
		docObj("type", "optional", "inner", docObj("type", "int64")),
		docObj("type", "array", "element", docObj("type", "string")),
		docObj("type", "id", "table", "items", "onDelete", "cascade"),
		docObj("type", "literal", "value", "x"),
		docObj("type", "vector", "dimensions", int64(3)),
	}
	for _, ty := range good {
		if _, err := parseFieldType(ty); err != nil {
			t.Errorf("%v: %v", ty["type"], err)
		}
	}
}

func TestPushSchemaRejectsScalarUnknownKey(t *testing.T) {
	schema := wire.Object{"tables": docObj("items", docObj(
		"fields", docObj("n", docObj("type", "int64", "optional", true)),
	))}
	err := NewStore().PushSchema(schema)
	re, ok := err.(*rtdberrors.RtDbError)
	if !ok || re.Code != rtdberrors.CodeBadRequest || !strings.Contains(re.Message, "optional") {
		t.Fatalf("want BAD_REQUEST naming the key, got %v", err)
	}
}

func TestChangeTypeRejectsScalarUnknownKey(t *testing.T) {
	s := migrateStore(t)
	_, err := ApplyMigration(s, []admin.Directive{admin.DirectiveChangeType{
		Table: "items", Field: "n", Cast: wire.CastToNumber,
		To: docObj("type", "int64", "optional", true),
	}}, false)
	re, ok := err.(*rtdberrors.RtDbError)
	if !ok || re.Code != rtdberrors.CodeBadRequest || !strings.Contains(re.Message, "optional") {
		t.Fatalf("want BAD_REQUEST naming the key, got %v", err)
	}
}
