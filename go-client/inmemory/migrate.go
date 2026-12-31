// The schema-migration engine — the Go port of rust in_memory/migrate.rs /
// swift InMemoryMigrate.swift: destructive-change detection (schema.go),
// the migration-directive interpreter (one function per directive kind,
// folding a working schema copy while rewriting the doc store), and the
// atomic plan/apply wrapper mirroring server migrate::plan/apply_migration.
package inmemory

import (
	"encoding/json"
	"math"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/paulrobello/par-rt-db/go-client/admin"
	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// ApplyMigration plans and applies a declarative migration. Structural
// directives fold into a working schema copy; data directives rewrite the
// doc map. A failed directive is atomic: the doc store is restored wholesale
// and the working schema was never installed. With dryRun the full plan is
// validated and affected_rows reported, but nothing commits.
func ApplyMigration(s *Store, directives []admin.Directive, dryRun bool) (admin.MigrateResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.schema == nil {
		return admin.MigrateResult{}, rtdberrors.New(rtdberrors.CodeBadRequest, "no schema pushed for migration")
	}
	old := cloneSchema(s.schema)
	planned := old
	touched := map[string]bool{}
	reports := make([]admin.DirectiveReport, 0, len(directives))
	snapshot := snapshotDocs(s)

	for _, d := range directives {
		report, table, err := applyMigrationDirective(s, &planned, d)
		if err != nil {
			s.docs = snapshot
			return admin.MigrateResult{}, err
		}
		reports = append(reports, report)
		if table != "" {
			touched[table] = true
		}
	}
	// ENH-028: directive folding must not invalidate a computed entry —
	// re-validate the derived schema (pure) before anything commits.
	if err := validateSchema(planned); err != nil {
		s.docs = snapshot
		return admin.MigrateResult{}, err
	}
	schemaJSON, err := schemaToWire(planned)
	if err != nil {
		s.docs = snapshot
		return admin.MigrateResult{}, err
	}
	if dryRun {
		s.docs = snapshot
		return admin.MigrateResult{Applied: false, Schema: schemaJSON, Directives: reports}, nil
	}
	s.schema = planned
	s.tables = map[string]*TableDef{}
	for name, def := range planned.Tables {
		s.tables[name] = def
	}
	advanceMigratedCounters(s, directives)
	notifySubs(s, touched)
	return admin.MigrateResult{Applied: true, Schema: schemaJSON, Directives: reports}, nil
}

// cloneSchema deep-copies a typed schema (directives mutate the working copy).
func cloneSchema(in *SchemaDef) *SchemaDef {
	out := &SchemaDef{Tables: map[string]*TableDef{}}
	for name, td := range in.Tables {
		out.Tables[name] = cloneTableDef(td)
	}
	return out
}

func cloneTableDef(in *TableDef) *TableDef {
	out := &TableDef{
		Fields:     map[string]FieldType{},
		Defaults:   map[string]wire.JSONValue{},
		Computed:   map[string]wire.ValueExpr{},
		SoftDelete: in.SoftDelete,
		InsertOnly: in.InsertOnly,
	}
	for k, v := range in.Fields {
		out.Fields[k] = cloneFieldType(v)
	}
	out.Indexes = append(out.Indexes, in.Indexes...)
	for i := range out.Indexes {
		out.Indexes[i].Fields = append([]string(nil), in.Indexes[i].Fields...)
		if in.Indexes[i].Vector != nil {
			v := *in.Indexes[i].Vector
			v.FilterFields = append([]string(nil), in.Indexes[i].Vector.FilterFields...)
			out.Indexes[i].Vector = &v
		}
		if in.Indexes[i].Language != nil {
			l := *in.Indexes[i].Language
			out.Indexes[i].Language = &l
		}
		if in.Indexes[i].WhereClause != nil {
			out.Indexes[i].WhereClause = cloneFilterExpr(in.Indexes[i].WhereClause)
		}
	}
	if in.TTL != nil {
		ttl := *in.TTL
		out.TTL = &ttl
	}
	if in.OwnerField != nil {
		v := *in.OwnerField
		out.OwnerField = &v
	}
	if in.CollaboratorsField != nil {
		v := *in.CollaboratorsField
		out.CollaboratorsField = &v
	}
	if in.UpdatedAtField != nil {
		v := *in.UpdatedAtField
		out.UpdatedAtField = &v
	}
	if in.AutoIncrementField != nil {
		v := *in.AutoIncrementField
		out.AutoIncrementField = &v
	}
	if in.Authorize != nil {
		out.Authorize = cloneFilterExpr(in.Authorize)
	}
	for k, v := range in.Defaults {
		out.Defaults[k] = v
	}
	if len(in.Constraints) > 0 {
		out.Constraints = make(map[string]FieldConstraints, len(in.Constraints))
		for k, v := range in.Constraints {
			out.Constraints[k] = cloneFieldConstraints(v)
		}
	}
	for k, v := range in.Computed {
		out.Computed[k] = cloneValueExpr(v)
	}
	if in.Description != nil {
		v := *in.Description
		out.Description = &v
	}
	if len(in.FieldDescriptions) > 0 {
		out.FieldDescriptions = make(map[string]string, len(in.FieldDescriptions))
		for k, v := range in.FieldDescriptions {
			out.FieldDescriptions[k] = v
		}
	}
	return out
}

// cloneFieldConstraints deep-copies one constraint set (fresh pointers, so a
// migration's working schema copy shares nothing with the old schema).
func cloneFieldConstraints(fc FieldConstraints) FieldConstraints {
	out := fc
	if fc.Min != nil {
		n := *fc.Min
		out.Min = &n
	}
	if fc.Max != nil {
		n := *fc.Max
		out.Max = &n
	}
	if fc.MinLength != nil {
		n := *fc.MinLength
		out.MinLength = &n
	}
	if fc.MaxLength != nil {
		n := *fc.MaxLength
		out.MaxLength = &n
	}
	if fc.Pattern != nil {
		s := *fc.Pattern
		out.Pattern = &s
	}
	return out
}

func cloneFieldType(in FieldType) FieldType {
	out := in
	if in.OnDelete != nil {
		v := *in.OnDelete
		out.OnDelete = &v
	}
	if in.Inner != nil {
		v := cloneFieldType(*in.Inner)
		out.Inner = &v
	}
	out.Variants = append([]FieldType(nil), in.Variants...)
	for i := range out.Variants {
		out.Variants[i] = cloneFieldType(out.Variants[i])
	}
	out.Fields = map[string]FieldType{}
	for k, v := range in.Fields {
		out.Fields[k] = cloneFieldType(v)
	}
	return out
}

func cloneFilterExpr(in wire.FilterExpr) wire.FilterExpr {
	b, err := json.Marshal(in)
	if err != nil {
		return in
	}
	out, err := wire.UnmarshalFilterExpr(b)
	if err != nil {
		return in
	}
	return out
}

func cloneValueExpr(in wire.ValueExpr) wire.ValueExpr {
	b, err := json.Marshal(in)
	if err != nil {
		return in
	}
	out, err := wire.UnmarshalValueExpr(b)
	if err != nil {
		return in
	}
	return out
}

// applyMigrationDirective validates and applies one directive: folds the
// structural effect into planned and rewrites the doc map. Returns the
// report and the touched table (for the notify fan-out).
func applyMigrationDirective(s *Store, planned **SchemaDef, d admin.Directive) (admin.DirectiveReport, string, error) {
	switch t := d.(type) {
	case admin.DirectiveRenameField:
		return applyRenameField(s, planned, t.Table, t.From, t.To)
	case admin.DirectiveRenameTable:
		return applyRenameTable(s, planned, t.From, t.To)
	case admin.DirectiveChangeType:
		return applyChangeType(s, planned, t)
	case admin.DirectiveDropField:
		return applyDropField(s, planned, t.Table, t.Field)
	case admin.DirectiveDropTable:
		return applyDropTable(s, planned, t.Name)
	case admin.DirectiveDropIndex:
		return applyDropIndex(s, planned, t.Table, t.Name)
	case admin.DirectiveSetDefault:
		return applySetDefault(s, planned, t.Table, t.Field, t.Value)
	case admin.DirectiveEvalExpr:
		return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeBadRequest, "evalExpr unsupported in-memory")
	default:
		return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeInternal, "unknown directive kind")
	}
}

func requireMigrateTable(schema *SchemaDef, name string) error {
	if _, ok := schema.Tables[name]; !ok {
		return rtdberrors.New(rtdberrors.CodeBadRequest, "table '"+name+"' does not exist")
	}
	return nil
}

// renameFieldRefs rewrites every reference to field `from` on `table` to
// `to`: index field lists, owner/collaborators/autoIncrement/updatedAt, and
// the ttl field (server migrate::rename_field_refs).
func renameFieldRefs(schema *SchemaDef, table, from, to string) {
	td := schema.Tables[table]
	if td == nil {
		return
	}
	for i := range td.Indexes {
		for j, f := range td.Indexes[i].Fields {
			if f == from {
				td.Indexes[i].Fields[j] = to
			}
		}
		if v := td.Indexes[i].Vector; v != nil {
			for j, f := range v.FilterFields {
				if f == from {
					v.FilterFields[j] = to
				}
			}
		}
		if td.Indexes[i].WhereClause != nil {
			td.Indexes[i].WhereClause = renamedFilterExpr(td.Indexes[i].WhereClause, from, to)
		}
	}
	if td.OwnerField != nil && *td.OwnerField == from {
		td.OwnerField = stringPtr(to)
	}
	if td.CollaboratorsField != nil && *td.CollaboratorsField == from {
		td.CollaboratorsField = stringPtr(to)
	}
	if td.AutoIncrementField != nil && *td.AutoIncrementField == from {
		td.AutoIncrementField = stringPtr(to)
	}
	if td.UpdatedAtField != nil && *td.UpdatedAtField == from {
		td.UpdatedAtField = stringPtr(to)
	}
	if td.TTL != nil && td.TTL.Field == from {
		td.TTL.Field = to
	}
	if td.Authorize != nil {
		td.Authorize = renamedFilterExpr(td.Authorize, from, to)
	}
}

// hasCaseTwin reports whether a name other than from differs from to only in
// case. Server physical names are lowercased, so the two would collide.
func hasCaseTwin[V any](names map[string]V, from, to string) bool {
	for name := range names {
		if name != from && strings.EqualFold(name, to) {
			return true
		}
	}
	return false
}

func applyRenameField(s *Store, planned **SchemaDef, table, from, to string) (admin.DirectiveReport, string, error) {
	if err := requireMigrateTable(*planned, table); err != nil {
		return admin.DirectiveReport{}, "", err
	}
	td := (*planned).Tables[table]
	if _, exists := td.Fields[to]; exists || hasCaseTwin(td.Fields, from, to) {
		return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeBadRequest,
			"rename target '"+table+"."+to+"' already exists")
	}
	fty, ok := td.Fields[from]
	if !ok {
		return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeBadRequest,
			"renamed field '"+table+"."+from+"' does not exist")
	}
	delete(td.Fields, from)
	td.Fields[to] = fty
	renameFieldRefs(*planned, table, from, to)
	// ENH-028: the computed map follows the rename — the entry keyed on the
	// renamed field moves, and every expression reference is rewritten.
	if keyed, had := td.Computed[from]; had {
		delete(td.Computed, from)
		td.Computed[to] = keyed
	}
	for k, expr := range td.Computed {
		td.Computed[k] = renamedValueExpr(expr, from, to)
	}
	// QA-002: defaults is keyed by field name the same way.
	if keyed, had := td.Defaults[from]; had {
		delete(td.Defaults, from)
		td.Defaults[to] = keyed
	}
	if text, had := td.FieldDescriptions[from]; had {
		delete(td.FieldDescriptions, from)
		td.FieldDescriptions[to] = text
	}
	affected := int64(0)
	for key, row := range s.docs {
		if key.Table != table {
			continue
		}
		value, present := row.Doc[from]
		if !present {
			continue
		}
		delete(row.Doc, from)
		row.Doc[to] = value
		affected++
	}
	return admin.DirectiveReport{Op: "renameField", AffectedRows: affected}, table, nil
}

// renamedFilterExpr rewrites every leaf field equal to from to to (server
// rename_filter_fields).
func renamedFilterExpr(expr wire.FilterExpr, from, to string) wire.FilterExpr {
	switch e := expr.(type) {
	case wire.FilterAnd:
		out := wire.FilterAnd{}
		for _, sub := range e.Exprs {
			out.Exprs = append(out.Exprs, renamedFilterExpr(sub, from, to))
		}
		return out
	case wire.FilterOr:
		out := wire.FilterOr{}
		for _, sub := range e.Exprs {
			out.Exprs = append(out.Exprs, renamedFilterExpr(sub, from, to))
		}
		return out
	case wire.FilterNot:
		return wire.FilterNot{Expr: renamedFilterExpr(e.Expr, from, to)}
	case wire.FilterIn:
		if e.Field == from {
			e.Field = to
		}
		return e
	case wire.FilterContains:
		if e.Field == from {
			e.Field = to
		}
		return e
	case wire.FilterExists:
		if e.Field == from {
			e.Field = to
		}
		return e
	case wire.FilterOlderThan:
		if e.Field == from {
			e.Field = to
		}
		return e
	default:
		field, value := leafField(expr)
		if field == from {
			switch expr.(type) {
			case wire.FilterEq:
				return wire.FilterEq{Field: to, Value: value}
			case wire.FilterNeq:
				return wire.FilterNeq{Field: to, Value: value}
			case wire.FilterGt:
				return wire.FilterGt{Field: to, Value: value}
			case wire.FilterGte:
				return wire.FilterGte{Field: to, Value: value}
			case wire.FilterLt:
				return wire.FilterLt{Field: to, Value: value}
			case wire.FilterLte:
				return wire.FilterLte{Field: to, Value: value}
			}
		}
		return expr
	}
}

// renamedValueExpr rewrites every field reference equal to from to to — the
// value-returning mirror of walkValueExprFields (server
// rename_value_expr_fields); case whens reuse renamedFilterExpr.
func renamedValueExpr(ve wire.ValueExpr, from, to string) wire.ValueExpr {
	switch e := ve.(type) {
	case wire.ValueField:
		if e.Field == from {
			return wire.ValueField{Field: to}
		}
		return e
	case wire.ValueLiteral, wire.ValueNow:
		return ve
	case wire.ValueConcat:
		out := wire.ValueConcat{}
		for _, p := range e.Parts {
			out.Parts = append(out.Parts, renamedValueExpr(p, from, to))
		}
		return out
	case wire.ValueCoalesce:
		out := wire.ValueCoalesce{}
		for _, p := range e.Parts {
			out.Parts = append(out.Parts, renamedValueExpr(p, from, to))
		}
		return out
	case wire.ValueAdd:
		return wire.ValueAdd{Left: renamedValueExpr(e.Left, from, to), Right: renamedValueExpr(e.Right, from, to)}
	case wire.ValueSub:
		return wire.ValueSub{Left: renamedValueExpr(e.Left, from, to), Right: renamedValueExpr(e.Right, from, to)}
	case wire.ValueMul:
		return wire.ValueMul{Left: renamedValueExpr(e.Left, from, to), Right: renamedValueExpr(e.Right, from, to)}
	case wire.ValueDiv:
		return wire.ValueDiv{Left: renamedValueExpr(e.Left, from, to), Right: renamedValueExpr(e.Right, from, to)}
	case wire.ValueLower:
		return wire.ValueLower{Value: renamedValueExpr(e.Value, from, to)}
	case wire.ValueUpper:
		return wire.ValueUpper{Value: renamedValueExpr(e.Value, from, to)}
	case wire.ValueTrim:
		return wire.ValueTrim{Value: renamedValueExpr(e.Value, from, to)}
	case wire.ValueCast:
		return wire.ValueCast{Value: renamedValueExpr(e.Value, from, to), To: e.To}
	case wire.ValueCase:
		out := wire.ValueCase{}
		for _, cw := range e.Whens {
			out.Whens = append(out.Whens, wire.CaseWhen{
				When: renamedFilterExpr(cw.When, from, to),
				Then: renamedValueExpr(cw.Then, from, to),
			})
		}
		out.Otherwise = renamedValueExpr(e.Otherwise, from, to)
		return out
	default:
		return ve
	}
}

// renameIDRefs returns ty with every id reference to from, at any depth,
// renamed to to.
func renameIDRefs(ty FieldType, from, to string) FieldType {
	if ty.Kind == "id" && ty.Table == from {
		ty.Table = to
	}
	if ty.Inner != nil {
		inner := renameIDRefs(*ty.Inner, from, to)
		ty.Inner = &inner
	}
	if ty.Variants != nil {
		variants := make([]FieldType, len(ty.Variants))
		for i, v := range ty.Variants {
			variants[i] = renameIDRefs(v, from, to)
		}
		ty.Variants = variants
	}
	if ty.Fields != nil {
		fields := make(map[string]FieldType, len(ty.Fields))
		for k, v := range ty.Fields {
			fields[k] = renameIDRefs(v, from, to)
		}
		ty.Fields = fields
	}
	return ty
}

func applyRenameTable(s *Store, planned **SchemaDef, from, to string) (admin.DirectiveReport, string, error) {
	if _, exists := (*planned).Tables[to]; exists || hasCaseTwin((*planned).Tables, from, to) {
		return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeBadRequest,
			"rename target table '"+to+"' already exists")
	}
	def, ok := (*planned).Tables[from]
	if !ok {
		return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeBadRequest,
			"renamed table '"+from+"' does not exist")
	}
	delete((*planned).Tables, from)
	// Id references to `from` follow the rename (onDelete preserved), the
	// renamed table's own included.
	tables := []*TableDef{def}
	for _, td := range (*planned).Tables {
		tables = append(tables, td)
	}
	for _, td := range tables {
		for fieldName, fieldTy := range td.Fields {
			td.Fields[fieldName] = renameIDRefs(fieldTy, from, to)
		}
	}
	(*planned).Tables[to] = def
	// Move the rows.
	var keys []rowKey
	for key := range s.docs {
		if key.Table == from {
			keys = append(keys, key)
		}
	}
	for _, key := range keys {
		row := s.docs[key]
		delete(s.docs, key)
		s.docs[rowKey{Table: to, ID: key.ID}] = row
	}
	return admin.DirectiveReport{Op: "renameTable", AffectedRows: 0}, to, nil
}

// castValidFor reports whether cast can coerce from old (server
// migrate::cast_valid_for).
func castValidFor(cast wire.Cast, old FieldType) bool {
	tag := old.Kind
	switch cast {
	case wire.CastToString:
		return tag == "string" || tag == "number" || tag == "boolean" || tag == "int64"
	case wire.CastToNumber:
		return tag == "string" || tag == "boolean" || tag == "int64"
	case wire.CastToInt64:
		return tag == "string" || tag == "number"
	case wire.CastToBoolean:
		return tag == "string" || tag == "number"
	default:
		return false
	}
}

// coerceValue is the pure coercion (server migrate::coerce_value): nil when
// the value cannot coerce under cast; toInt64 emits the canonical decimal
// string, toNumber a JSON number.
func coerceValue(cast wire.Cast, value wire.JSONValue) wire.JSONValue {
	out, err := func() (wire.JSONValue, error) {
		switch cast {
		case wire.CastToString:
			if text, ok := valueText(value); ok {
				return wire.String(text), nil
			}
			return nil, rtdberrors.New(rtdberrors.CodeInternal, "not coercible")
		case wire.CastToNumber:
			switch t := value.(type) {
			case wire.String:
				f, err := strconvParseFloatStrict(string(t))
				if err != nil {
					return nil, rtdberrors.New(rtdberrors.CodeInternal, "not coercible")
				}
				return jsonNumberFromF64(f), nil
			case wire.Number:
				return value, nil
			case wire.Bool:
				if bool(t) {
					return wire.Number("1"), nil
				}
				return wire.Number("0"), nil
			}
			return nil, rtdberrors.New(rtdberrors.CodeInternal, "not coercible")
		case wire.CastToInt64:
			switch t := value.(type) {
			case wire.String:
				if isInt64String(t) {
					return t, nil
				}
			case wire.Number:
				if i, ok := parseI64(string(t)); ok {
					return wire.String(formatI64(i)), nil
				}
				// A whole number coerces however it is spelled (7.0, 1e3).
				const limit = 1 << 63
				if f := jsonNumberF64(t); f == math.Trunc(f) && f >= -limit && f < limit {
					return wire.String(formatI64(int64(f))), nil
				}
			}
			return nil, rtdberrors.New(rtdberrors.CodeInternal, "not coercible")
		case wire.CastToBoolean:
			switch t := value.(type) {
			case wire.String:
				switch string(t) {
				case "true", "1":
					return wire.Bool(true), nil
				case "false", "0":
					return wire.Bool(false), nil
				}
			case wire.Number:
				f := jsonNumberF64(t)
				return wire.Bool(f != 0), nil
			}
			return nil, rtdberrors.New(rtdberrors.CodeInternal, "not coercible")
		default:
			return nil, rtdberrors.New(rtdberrors.CodeInternal, "unknown cast")
		}
	}()
	if err != nil {
		return nil
	}
	return out
}

// decimalText is the finite decimal texts the server's str::parse::<f64> reads:
// ASCII digits, no blanks, hex or digit separators.
var decimalText = regexp.MustCompile(`^[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?$`)

func strconvParseFloatStrict(s string) (float64, error) {
	if !decimalText.MatchString(s) {
		return 0, rtdberrors.New(rtdberrors.CodeInternal, "not numeric")
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || isInfOrNaN(f) {
		return 0, rtdberrors.New(rtdberrors.CodeInternal, "not numeric")
	}
	return f, nil
}

func applyChangeType(s *Store, planned **SchemaDef, t admin.DirectiveChangeType) (admin.DirectiveReport, string, error) {
	newTy, err := parseFieldType(t.To)
	if err != nil {
		return admin.DirectiveReport{}, "", err
	}
	if err := requireMigrateTable(*planned, t.Table); err != nil {
		return admin.DirectiveReport{}, "", err
	}
	td := (*planned).Tables[t.Table]
	oldTy, ok := td.Fields[t.Field]
	if !ok {
		return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeBadRequest,
			"changed field '"+t.Table+"."+t.Field+"' does not exist")
	}
	source := oldTy
	if oldTy.Kind == "optional" {
		if newTy.Kind != "optional" {
			return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeBadRequest,
				"changeType for "+t.Table+"."+t.Field+" requires an optional target for an optional source")
		}
		source = *oldTy.Inner
	}
	if !castValidFor(t.Cast, source) {
		return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeBadRequest,
			"cast "+string(t.Cast)+" is not valid for "+t.Table+"."+t.Field)
	}
	// A computed field holds what its expression gives, never a supplied value.
	expr, computed := td.Computed[t.Field]
	if _, null := t.Default.(wire.Null); computed && t.Default != nil && !null {
		return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeBadRequest,
			"changeType default target '"+t.Table+"."+t.Field+"' is a computed field")
	}
	coerceToTarget := func(v wire.JSONValue) wire.JSONValue {
		if out := coerceValue(t.Cast, v); out != nil && validateValue(*newTy, out) {
			return out
		}
		return nil
	}
	var fallback wire.JSONValue
	// A null default is no default, as the server decodes it.
	if _, null := t.Default.(wire.Null); t.Default != nil && !null {
		if fallback = coerceToTarget(t.Default); fallback == nil {
			return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeBadRequest,
				"changeType default for "+t.Table+"."+t.Field+" is not representable under cast "+string(t.Cast))
		}
	}
	// The new type goes in first so the constraint check reads it; a failed
	// directive discards the planned schema.
	td.Fields[t.Field] = *newTy
	if err := checkPredicatesFit(td, t.Table, t.Field); err != nil {
		return admin.DirectiveReport{}, "", err
	}
	if err := checkAuthorizeFits(td, t.Table, t.Field); err != nil {
		return admin.DirectiveReport{}, "", err
	}
	var rows []rowKey
	for key := range s.docs {
		if key.Table == t.Table {
			rows = append(rows, key)
		}
	}
	sort.Slice(rows, func(a, b int) bool { return rows[a].ID < rows[b].ID })
	affected := int64(0)
	for _, key := range rows {
		row := s.docs[key]
		original, present := row.Doc[t.Field]
		if _, null := original.(wire.Null); !present || null {
			continue
		}
		affected++
		next := coerceToTarget(original)
		if next == nil {
			next = fallback
		}
		if next == nil {
			return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeBadRequest,
				"changeType cannot coerce value in "+t.Table+"."+row.ID+
					" ("+canonical(original)+") and no default given")
		}
		if err := checkConstraintsForField(td, t.Field, next); err != nil {
			return admin.DirectiveReport{}, "", err
		}
		row.Doc[t.Field] = next
		if computed {
			only := *td
			only.Computed = map[string]wire.ValueExpr{t.Field: expr}
			stamped, err := stampComputed(&only, row.Doc, s.now())
			if err != nil {
				return admin.DirectiveReport{}, "", err
			}
			row.Doc = stamped
			value, present := stamped[t.Field]
			if fits := present && validateValue(*newTy, value) || !present && newTy.Kind == "optional"; !fits {
				return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeBadRequest,
					"changeType of computed field '"+t.Table+"."+t.Field+
						"': its expression does not give the new type (doc "+row.ID+")")
			}
		}
	}
	return admin.DirectiveReport{Op: "changeType", AffectedRows: affected}, t.Table, nil
}

// checkPredicatesFit: the server rebuilds every partial index whose predicate
// reads a retyped field, so each predicate's literals must fit the new type.
func checkPredicatesFit(td *TableDef, table, field string) error {
	var unfit []string
	for _, ix := range td.Indexes {
		if ix.Search || ix.Vector != nil || ix.WhereClause == nil {
			continue
		}
		reads := false
		walkFilterExprFieldNames(ix.WhereClause, func(name string) { reads = reads || name == field })
		if reads && validateFilterExpr(ix.WhereClause, td) != nil {
			unfit = append(unfit, ix.Name)
		}
	}
	if len(unfit) > 0 {
		return rtdberrors.New(rtdberrors.CodeBadRequest,
			"drop index '"+strings.Join(unfit, "', '")+"' before changing the type of field '"+table+"."+field+"'")
	}
	return nil
}

// checkAuthorizeFits: a user scan checks authorize against the field types, so
// a literal that no longer fits would fail every scan.
func checkAuthorizeFits(td *TableDef, table, field string) error {
	if td.Authorize == nil {
		return nil
	}
	reads := false
	walkFilterExprFieldNames(td.Authorize, func(name string) { reads = reads || name == field })
	if reads && validateFilterExpr(withSamplePrincipal(td.Authorize), td) != nil {
		return rtdberrors.New(rtdberrors.CodeBadRequest, "cannot change the type of field '"+table+"."+field+
			"': the authorize predicate would no longer fit it (amend authorize first)")
	}
	return nil
}

func applyDropField(s *Store, planned **SchemaDef, table, field string) (admin.DirectiveReport, string, error) {
	if err := requireMigrateTable(*planned, table); err != nil {
		return admin.DirectiveReport{}, "", err
	}
	td := (*planned).Tables[table]
	if _, ok := td.Fields[field]; !ok {
		return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeBadRequest,
			"dropped field '"+table+"."+field+"' does not exist")
	}
	// ENH-028: a computed expression reading the dropped field would dangle —
	// reject, naming the computed field, so the caller amends the map first.
	var computedOffender string
	for name, expr := range td.Computed {
		referenced := false
		walkValueExprFields(expr, func(name2 string) {
			if name2 == field {
				referenced = true
			}
		})
		if referenced {
			computedOffender = name
			break
		}
	}
	if computedOffender != "" {
		return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeBadRequest,
			"cannot drop field '"+table+"."+field+"': it is referenced by computed field '"+
				table+"."+computedOffender+"'; drop the computed field first")
	}
	// Server migrate::apply_drop_field: an index that names the field must be
	// dropped first.
	var blocking []string
	for _, ix := range td.Indexes {
		reads := false
		if ix.WhereClause != nil {
			walkFilterExprFieldNames(ix.WhereClause, func(name string) { reads = reads || name == field })
		}
		if reads || slices.Contains(ix.Fields, field) || (ix.Vector != nil && slices.Contains(ix.Vector.FilterFields, field)) {
			blocking = append(blocking, ix.Name)
		}
	}
	if len(blocking) > 0 {
		return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeBadRequest,
			"drop index '"+strings.Join(blocking, "', '")+"' before dropping field '"+table+"."+field+"'")
	}
	delete(td.Fields, field)
	delete(td.FieldDescriptions, field)
	if td.OwnerField != nil && *td.OwnerField == field {
		td.OwnerField = nil
	}
	if td.CollaboratorsField != nil && *td.CollaboratorsField == field {
		td.CollaboratorsField = nil
	}
	delete(td.Computed, field)
	affected := int64(0)
	for key, row := range s.docs {
		if key.Table != table {
			continue
		}
		if _, present := row.Doc[field]; present {
			delete(row.Doc, field)
			affected++
		}
	}
	return admin.DirectiveReport{Op: "dropField", AffectedRows: affected}, table, nil
}

func applyDropTable(s *Store, planned **SchemaDef, name string) (admin.DirectiveReport, string, error) {
	if err := requireMigrateTable(*planned, name); err != nil {
		return admin.DirectiveReport{}, "", err
	}
	count := int64(0)
	for key := range s.docs {
		if key.Table == name {
			count++
		}
	}
	delete((*planned).Tables, name)
	for key := range s.docs {
		if key.Table == name {
			delete(s.docs, key)
		}
	}
	return admin.DirectiveReport{Op: "dropTable", AffectedRows: count}, name, nil
}

func applyDropIndex(s *Store, planned **SchemaDef, table, name string) (admin.DirectiveReport, string, error) {
	if err := requireMigrateTable(*planned, table); err != nil {
		return admin.DirectiveReport{}, "", err
	}
	td := (*planned).Tables[table]
	found := false
	for _, idx := range td.Indexes {
		if idx.Name == name {
			found = true
			break
		}
	}
	if !found {
		return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeBadRequest,
			"dropped index '"+table+"."+name+"' does not exist")
	}
	kept := td.Indexes[:0]
	for _, idx := range td.Indexes {
		if idx.Name != name {
			kept = append(kept, idx)
		}
	}
	td.Indexes = kept
	return admin.DirectiveReport{Op: "dropIndex", AffectedRows: 0}, table, nil
}

func applySetDefault(s *Store, planned **SchemaDef, table, field string, value wire.JSONValue) (admin.DirectiveReport, string, error) {
	if err := requireMigrateTable(*planned, table); err != nil {
		return admin.DirectiveReport{}, "", err
	}
	td := (*planned).Tables[table]
	if _, ok := td.Fields[field]; !ok {
		return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeBadRequest,
			"setDefault target '"+table+"."+field+"' does not exist")
	}
	// A computed field holds what its expression gives, never a supplied value.
	if _, computed := td.Computed[field]; computed {
		return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeBadRequest,
			"setDefault target '"+table+"."+field+"' is a computed field")
	}
	if !validateValue(td.Fields[field], value) {
		return admin.DirectiveReport{}, "", rtdberrors.New(rtdberrors.CodeSchemaViolation,
			"setDefault value for '"+table+"."+field+"' does not match the field's declared type")
	}
	if err := checkConstraintsForField(td, field, value); err != nil {
		return admin.DirectiveReport{}, "", err
	}
	affected := int64(0)
	for key, row := range s.docs {
		if key.Table != table {
			continue
		}
		if _, present := row.Doc[field]; !present {
			row.Doc[field] = value
			affected++
		}
	}
	if err := checkCounterSuccessor(s, td, table, field); err != nil {
		return admin.DirectiveReport{}, "", err
	}
	return admin.DirectiveReport{Op: "setDefault", AffectedRows: affected}, table, nil
}

// checkCounterSuccessor refuses a row holding the highest int64 in the
// autoIncrementField: no insert could be numbered after it.
func checkCounterSuccessor(s *Store, td *TableDef, table, field string) error {
	if td.AutoIncrementField == nil || *td.AutoIncrementField != field || highestStored(s, table, field) < math.MaxInt64 {
		return nil
	}
	return rtdberrors.New(rtdberrors.CodeBadRequest,
		"setDefault on '"+table+"."+field+"' leaves a value the autoIncrementField cannot count past")
}

// highestStored is the largest int64 the table's rows hold in field, or 0.
func highestStored(s *Store, table, field string) int64 {
	highest := int64(0)
	for key, row := range s.docs {
		if key.Table != table {
			continue
		}
		if text, ok := row.Doc[field].(wire.String); ok {
			if v, ok := parseI64(string(text)); ok {
				highest = max(highest, v)
			}
		}
	}
	return highest
}

// advanceMigratedCounters moves every counter past the stored values after a
// committed setDefault, so later inserts do not repeat them. It reads the final
// schema, not the directive's names: a later rename changes those.
func advanceMigratedCounters(s *Store, directives []admin.Directive) {
	if !slices.ContainsFunc(directives, func(d admin.Directive) bool {
		_, ok := d.(admin.DirectiveSetDefault)
		return ok
	}) {
		return
	}
	for name, td := range s.tables {
		if td.AutoIncrementField != nil {
			s.autoIncrementCounters[name] = max(s.autoIncrementCounters[name], highestStored(s, name, *td.AutoIncrementField))
		}
	}
}

// schemaToWire renders the typed schema back to its wire JSON shape (the
// inverse of parseSchema) for MigrateResult.schema.
func schemaToWire(schema *SchemaDef) (wire.JSONValue, error) {
	tables := wire.Object{}
	names := make([]string, 0, len(schema.Tables))
	for name := range schema.Tables {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		td, err := tableDefToWire(schema.Tables[name])
		if err != nil {
			return nil, err
		}
		tables[name] = td
	}
	return wire.Object{"tables": tables}, nil
}

func tableDefToWire(td *TableDef) (wire.JSONValue, error) {
	out := wire.Object{}
	fields := wire.Object{}
	for name, fty := range td.Fields {
		fv, err := fieldTypeToWire(fty)
		if err != nil {
			return nil, err
		}
		fields[name] = fv
	}
	out["fields"] = fields
	{
		// The server's derived-schema serialization always carries indexes
		// (an empty Vec serializes as []), so the migrate result does too.
		indexes := wire.Array{}
		for _, idx := range td.Indexes {
			io := wire.Object{"name": wire.String(idx.Name), "fields": strArrayWire(idx.Fields)}
			if idx.Search {
				io["search"] = wire.Bool(true)
			}
			if idx.Unique {
				io["unique"] = wire.Bool(true)
			}
			if idx.Vector != nil {
				vo := wire.Object{"dimensions": wire.Number(formatI64(int64(idx.Vector.Dimensions)))}
				if len(idx.Vector.FilterFields) > 0 {
					vo["filterFields"] = strArrayWire(idx.Vector.FilterFields)
				}
				if idx.Vector.Metric != "" && idx.Vector.Metric != "cosine" {
					vo["metric"] = wire.String(idx.Vector.Metric)
				}
				io["vector"] = vo
			}
			if idx.WhereClause != nil {
				fv, err := filterToJSONValue(idx.WhereClause)
				if err != nil {
					return nil, err
				}
				io["where"] = fv
			}
			if idx.Language != nil {
				io["language"] = wire.String(*idx.Language)
			}
			indexes = append(indexes, io)
		}
		out["indexes"] = indexes
	}
	if td.OwnerField != nil {
		out["ownerField"] = wire.String(*td.OwnerField)
	}
	if td.CollaboratorsField != nil {
		out["collaboratorsField"] = wire.String(*td.CollaboratorsField)
	}
	if td.UpdatedAtField != nil {
		out["updatedAtField"] = wire.String(*td.UpdatedAtField)
	}
	if td.AutoIncrementField != nil {
		out["autoIncrementField"] = wire.String(*td.AutoIncrementField)
	}
	if td.TTL != nil {
		to := wire.Object{"field": wire.String(td.TTL.Field)}
		if td.TTL.DefaultDurationMs != nil {
			to["defaultDurationMs"] = wire.Number(formatI64(*td.TTL.DefaultDurationMs))
		}
		out["ttl"] = to
	}
	if td.Authorize != nil {
		fv, err := filterToJSONValue(td.Authorize)
		if err != nil {
			return nil, err
		}
		out["authorize"] = fv
	}
	if len(td.Defaults) > 0 {
		defaults := wire.Object{}
		for k, v := range td.Defaults {
			defaults[k] = v
		}
		out["defaults"] = defaults
	}
	if len(td.Constraints) > 0 {
		constraints := wire.Object{}
		for k, fc := range td.Constraints {
			fo := wire.Object{}
			if fc.Min != nil {
				fo["min"] = *fc.Min
			}
			if fc.Max != nil {
				fo["max"] = *fc.Max
			}
			if fc.MinLength != nil {
				fo["minLength"] = wire.Number(formatI64(*fc.MinLength))
			}
			if fc.MaxLength != nil {
				fo["maxLength"] = wire.Number(formatI64(*fc.MaxLength))
			}
			if fc.Pattern != nil {
				fo["pattern"] = wire.String(*fc.Pattern)
			}
			constraints[k] = fo
		}
		out["constraints"] = constraints
	}
	if len(td.Computed) > 0 {
		computed := wire.Object{}
		for k, v := range td.Computed {
			cv, err := valueExprToJSONValue(v)
			if err != nil {
				return nil, err
			}
			computed[k] = cv
		}
		out["computed"] = computed
	}
	if td.SoftDelete {
		out["softDelete"] = wire.Bool(true)
	}
	if td.InsertOnly {
		out["insertOnly"] = wire.Bool(true)
	}
	if td.Description != nil {
		out["description"] = wire.String(*td.Description)
	}
	if len(td.FieldDescriptions) > 0 {
		fd := wire.Object{}
		for k, v := range td.FieldDescriptions {
			fd[k] = wire.String(v)
		}
		out["fieldDescriptions"] = fd
	}
	return out, nil
}

func fieldTypeToWire(fty FieldType) (wire.JSONValue, error) {
	out := wire.Object{"type": wire.String(fty.Kind)}
	switch fty.Kind {
	case "id":
		out["table"] = wire.String(fty.Table)
		if fty.OnDelete != nil {
			out["onDelete"] = wire.String(string(*fty.OnDelete))
		}
	case "literal":
		out["value"] = fty.Value
	case "optional":
		v, err := fieldTypeToWire(*fty.Inner)
		if err != nil {
			return nil, err
		}
		out["inner"] = v
	case "array":
		v, err := fieldTypeToWire(*fty.Inner)
		if err != nil {
			return nil, err
		}
		out["element"] = v
	case "record":
		v, err := fieldTypeToWire(*fty.Inner)
		if err != nil {
			return nil, err
		}
		out["value"] = v
	case "union":
		variants := wire.Array{}
		for _, v := range fty.Variants {
			vv, err := fieldTypeToWire(v)
			if err != nil {
				return nil, err
			}
			variants = append(variants, vv)
		}
		out["variants"] = variants
	case "object":
		fields := wire.Object{}
		for k, v := range fty.Fields {
			vv, err := fieldTypeToWire(v)
			if err != nil {
				return nil, err
			}
			fields[k] = vv
		}
		out["fields"] = fields
	case "vector":
		out["dimensions"] = wire.Number(formatI64(int64(fty.Dimensions)))
	}
	return out, nil
}

func strArrayWire(ss []string) wire.Array {
	out := make(wire.Array, len(ss))
	for i, s := range ss {
		out[i] = wire.String(s)
	}
	return out
}
