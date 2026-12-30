// EvalValueExpr sanity cases — the deep computed-field coverage arrives with
// the write-step tests (rust in_memory/tests/computed.rs); these pin the
// interpreter's core semantics the stamp chain depends on.
package inmemory

import (
	"strings"
	"testing"

	"github.com/paulrobello/par-rt-db/go-client/dsl"
	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

func evalExpr(t *testing.T, expr wire.ValueExpr, doc wire.Object, now int64) wire.JSONValue {
	t.Helper()
	v, err := EvalValueExpr(expr, doc, now, nil)
	if err != nil {
		t.Fatalf("eval: %v", err)
	}
	return v
}

func TestEvalValueExprBasics(t *testing.T) {
	doc := docObj("name", "Ada", "n", int64(2), "empty", nil)
	if got := evalExpr(t, wire.ValueField{Field: "name"}, doc, 5); !jsonEq(got, wire.String("Ada")) {
		t.Fatalf("field text extraction: %v", got)
	}
	if got := evalExpr(t, wire.ValueField{Field: "missing"}, doc, 5); !jsonEq(got, wire.Null{}) {
		t.Fatalf("missing field: %v", got)
	}
	if got := evalExpr(t, wire.ValueField{Field: "empty"}, doc, 5); !jsonEq(got, wire.Null{}) {
		t.Fatalf("null field: %v", got)
	}
	if got := evalExpr(t, wire.ValueLiteral{Value: wire.String("x")}, doc, 5); !jsonEq(got, wire.String("x")) {
		t.Fatalf("literal: %v", got)
	}
	if got := evalExpr(t, wire.ValueNow{}, doc, 5); !jsonEq(got, wire.Number("5")) {
		t.Fatalf("now: %v", got)
	}
	concat := wire.ValueConcat{Parts: []wire.ValueExpr{
		wire.ValueField{Field: "name"}, wire.ValueLiteral{Value: wire.String("!")},
		wire.ValueField{Field: "empty"},
	}}
	if got := evalExpr(t, concat, doc, 5); !jsonEq(got, wire.String("Ada!")) {
		t.Fatalf("concat skips null parts: %v", got)
	}
	add := wire.ValueAdd{Left: wire.ValueField{Field: "n"}, Right: wire.ValueLiteral{Value: wire.Number("3")}}
	if got := evalExpr(t, add, doc, 5); !jsonEq(got, wire.Number("5")) {
		t.Fatalf("add: %v", got)
	}
	// SQL-NULL propagation precedes the div-zero check (null / 0 is null).
	divNull := wire.ValueDiv{Left: wire.ValueField{Field: "empty"}, Right: wire.ValueLiteral{Value: wire.Number("0")}}
	if got := evalExpr(t, divNull, doc, 5); !jsonEq(got, wire.Null{}) {
		t.Fatalf("null propagation: %v", got)
	}
	coalesce := wire.ValueCoalesce{Parts: []wire.ValueExpr{
		wire.ValueField{Field: "empty"}, wire.ValueLiteral{Value: wire.Number("7")},
	}}
	if got := evalExpr(t, coalesce, doc, 5); !jsonEq(got, wire.Number("7")) {
		t.Fatalf("coalesce: %v", got)
	}
	casted := wire.ValueCast{Value: wire.ValueLiteral{Value: wire.String("42")}, To: wire.CastToInt64}
	if got := evalExpr(t, casted, doc, 5); !jsonEq(got, wire.Number("42")) {
		t.Fatalf("cast toInt64: %v", got)
	}
	// A float-spelled number is NOT integral for toInt64, even when whole.
	floatCast := wire.ValueCast{Value: wire.ValueLiteral{Value: wire.Number("3.0")}, To: wire.CastToInt64}
	if _, err := EvalValueExpr(floatCast, doc, 5, nil); err == nil {
		t.Fatal("cast 3.0 to int64 should fail")
	}
}

func TestStampComputedRemovesNullAndOverwrites(t *testing.T) {
	table := &TableDef{
		Fields: map[string]FieldType{
			"a":     {Kind: "number"},
			"b":     {Kind: "number"},
			"shout": {Kind: "optional", Inner: ptrField(FieldType{Kind: "string"})},
		},
		Computed: map[string]wire.ValueExpr{
			"shout": wire.ValueUpper{Value: wire.ValueField{Field: "a"}},
			"doubled": wire.ValueMul{
				Left: wire.ValueField{Field: "b"}, Right: wire.ValueLiteral{Value: wire.Number("2")},
			},
		},
	}
	doc := docObj("a", nil, "b", int64(3), "shout", "client-noise")
	out, err := stampComputed(table, doc, 5)
	if err != nil {
		t.Fatalf("stamp: %v", err)
	}
	if _, present := out["shout"]; present {
		t.Fatal("null computed result must remove the key (client-supplied value included)")
	}
	if got := out["doubled"]; !jsonEq(got, wire.Number("6")) {
		t.Fatalf("doubled: %v", got)
	}
}

func TestComputedPushValidationRejectsUndeclaredReference(t *testing.T) {
	bad := buildSchema(func(b *dsl.SchemaBuilder) {
		b.Table("items", func(tb *dsl.TableBuilder) {
			tb.Field("name", dsl.Str()).
				Field("shout", dsl.Optional(dsl.Str())).
				Computed("shout", wire.ValueUpper{Value: wire.ValueField{Field: "ghost"}})
		})
	})
	_, err := parseSchema(bad)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	schema := parseSchemaOrDie(t, bad)
	err = validateSchema(schema)
	re, ok := err.(*rtdberrors.RtDbError)
	if !ok || re.Code != rtdberrors.CodeBadRequest {
		t.Fatalf("got: %v", err)
	}
	if !strings.Contains(re.Message, "references undeclared field 'ghost'") {
		t.Fatalf("got: %s", re.Message)
	}
}

// RT-164: an integral interpreter result stores the canonical decimal STRING on
// an Int64-declared field (through Optional); Number-declared fields and every
// non-i64 value keep their form (server stamp.rs::normalize_computed_value).
func TestStampComputedInt64ResultsStoreDecimalStrings(t *testing.T) {
	cast64 := func(v wire.JSONValue) wire.ValueExpr {
		return wire.ValueCast{Value: wire.ValueLiteral{Value: v}, To: wire.CastToInt64}
	}
	table := &TableDef{
		Fields: map[string]FieldType{
			"n":    {Kind: "int64"},
			"optN": {Kind: "optional", Inner: ptrField(FieldType{Kind: "int64"})},
			"f":    {Kind: "number"},
		},
		Computed: map[string]wire.ValueExpr{
			"n":    cast64(wire.Number("42")),
			"optN": cast64(wire.Number("42")),
			"f":    cast64(wire.Number("42")),
			"frac": wire.ValueDiv{
				Left:  wire.ValueLiteral{Value: wire.Number("9")},
				Right: wire.ValueLiteral{Value: wire.Number("2")},
			},
		},
	}
	// `frac` is int64-declared: normalization only rewrites i64-shaped results,
	// so a non-integral f64 arithmetic result passes through untouched.
	table.Fields["frac"] = FieldType{Kind: "int64"}
	out, err := stampComputed(table, wire.Object{}, 5)
	if err != nil {
		t.Fatalf("stamp: %v", err)
	}
	if got, ok := out["n"].(wire.String); !ok || got != "42" {
		t.Fatalf("int64 computed must store \"42\", got %#v", out["n"])
	}
	if got, ok := out["optN"].(wire.String); !ok || got != "42" {
		t.Fatalf("optional<int64> computed must store \"42\", got %#v", out["optN"])
	}
	if _, ok := out["f"].(wire.Number); !ok {
		t.Fatalf("number-declared computed must keep its number form, got %#v", out["f"])
	}
	if got, ok := out["frac"].(wire.Number); !ok || got != "4.5" {
		t.Fatalf("non-i64 result must pass through, got %#v", out["frac"])
	}
}

func TestFractionTextFollowsTheServer(t *testing.T) {
	for in, want := range map[string]string{
		"12.5": "12.5", "1234567.89": "1234567.89", "1700000000000.5": "1700000000000.5",
		"0.00001": "0.00001", "-0.000015": "-0.000015", "1e-05": "0.00001",
		"0.0000015": "1.5e-6", "-1e-7": "-1e-7",
	} {
		if got, _ := valueText(wire.Number(in)); got != want {
			t.Errorf("%s: got %s, want %s", in, got, want)
		}
		if got, _ := valueText(wire.Array{wire.Number(in)}); got != "["+want+"]" {
			t.Errorf("[%s]: got %s", in, got)
		}
	}
}

func TestFieldTextIsThatOfTheStoredForm(t *testing.T) {
	for in, want := range map[string]string{
		"1e16": "10000000000000000", "1.5e+17": "150000000000000000", "-1e17": "-100000000000000000",
		"100000000000000000": "100000000000000000", "1e20": "1e+20", "5.0": "5", "-0.0": "0",
		"[1e17]": "[100000000000000000]",
	} {
		value, err := wire.UnmarshalJSON([]byte(in))
		if err != nil {
			t.Fatal(err)
		}
		got, err := EvalValueExpr(wire.ValueField{Field: "n"}, wire.Object{"n": value}, 0, nil)
		if err != nil || got != wire.String(want) {
			t.Errorf("%s: got %v (%v), want %s", in, got, err, want)
		}
	}
}
