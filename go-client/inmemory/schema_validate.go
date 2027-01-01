// Push-time schema validation and destructive-change detection — the port of
// swift InMemoryMigrate.swift's validation half / server schema.rs::validate
// and ddl.rs::detect_destructive_changes. The semantics corpus pins the error
// CODES of every rejection (its pushError cases).
package inmemory

import (
	"encoding/json"
	"errors"
	"reflect"
	"regexp"
	"strings"

	rtdberrors "github.com/paulrobello/par-rt-db/go-client/errors"
	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// maxTableColumns is how many columns Postgres takes in one table.
const maxTableColumns = 1600

// literalSet returns the values a finite literal-union (or lone literal)
// accepts; nil when the type is not a finite set (server schema::literal_set).
func literalSet(ty FieldType) []wire.JSONValue {
	switch ty.Kind {
	case "literal":
		return []wire.JSONValue{ty.Value}
	case "union":
		if len(ty.Variants) == 0 {
			return nil
		}
		var values []wire.JSONValue
		for _, v := range ty.Variants {
			if v.Kind != "literal" {
				return nil
			}
			values = append(values, v.Value)
		}
		return values
	default:
		return nil
	}
}

// isWideningOf reports whether next is a safe widening of old (server
// schema::is_widening_of). Two widenings are recognized: finite literal sets
// (a superset growth) and object-shape widening — adding optional fields to a
// nested object shape inside array<object> elements (or a directly-nested
// object field), see isObjectShapeWidening.
func isWideningOf(old, next FieldType) bool {
	oldValues := literalSet(old)
	newValues := literalSet(next)
	if oldValues != nil && newValues != nil {
		subset := true
		for _, ov := range oldValues {
			found := false
			for _, nv := range newValues {
				if jsonEq(nv, ov) {
					found = true
					break
				}
			}
			if !found {
				subset = false
				break
			}
		}
		if subset {
			return true
		}
	}
	return isObjectShapeWidening(old, next)
}

// isObjectShapeWidening is the object-shape half of isWideningOf (server
// schema::is_object_shape_widening): array recurses into the element (one
// layer — enough for array<object>), object accepts only when every field
// present in old is still present in next and itself unchanged or a safe
// widening, and every field only in next is optional (so objects stored before
// the push still validate). Anything else is not an object-shape widening.
func isObjectShapeWidening(old, next FieldType) bool {
	if old.Kind == "array" && next.Kind == "array" {
		return isObjectShapeWidening(*old.Inner, *next.Inner)
	}
	if old.Kind == "object" && next.Kind == "object" {
		for name, oldTy := range old.Fields {
			newTy, ok := next.Fields[name]
			if !ok {
				return false
			}
			if !stripOnDelete(newTy).Equal(stripOnDelete(oldTy)) && !isWideningOf(oldTy, newTy) {
				return false
			}
		}
		for name, newTy := range next.Fields {
			if _, ok := old.Fields[name]; !ok && newTy.Kind != "optional" {
				return false
			}
		}
		return true
	}
	return false
}

// stripOnDelete returns ty with onDelete stripped from id fields, recursing
// through every compositor — adding or changing an action is additive.
func stripOnDelete(ty FieldType) FieldType {
	switch ty.Kind {
	case "id":
		if ty.OnDelete == nil {
			return ty
		}
		return FieldType{Kind: "id", Table: ty.Table}
	case "optional":
		return FieldType{Kind: "optional", Inner: ptrField(stripOnDelete(*ty.Inner))}
	case "union":
		out := FieldType{Kind: "union"}
		for _, v := range ty.Variants {
			out.Variants = append(out.Variants, stripOnDelete(v))
		}
		return out
	case "array":
		return FieldType{Kind: "array", Inner: ptrField(stripOnDelete(*ty.Inner))}
	case "object":
		out := FieldType{Kind: "object", Fields: map[string]FieldType{}}
		for k, v := range ty.Fields {
			out.Fields[k] = stripOnDelete(v)
		}
		return out
	case "record":
		return FieldType{Kind: "record", Inner: ptrField(stripOnDelete(*ty.Inner))}
	default:
		return ty
	}
}

func ptrField(f FieldType) *FieldType { return &f }

// grandfatherTrgm (FM-30) flips Trgm to true on any search index in next that
// was already a search index in old (i.e. predates the trgm flag) and did not
// explicitly declare trgm on this push. Mutates next in place; a no-op when
// old is nil (first-ever push) or for a table/index absent from old (a
// genuinely new search index stays opt-in). Idempotent. Ports
// core::engine::grandfather_trgm.
//
// Must run BEFORE detectDestructiveChanges (which deliberately does NOT
// compare Trgm — a create-time-only flag, like SoftDelete) so old and next
// agree on it by the time that comparison runs, and before next is stored,
// so the flip is persisted rather than recomputed at every query site.
func grandfatherTrgm(old, next *SchemaDef) {
	if old == nil {
		return
	}
	for tableName, newTable := range next.Tables {
		oldTable, ok := old.Tables[tableName]
		if !ok {
			continue
		}
		for i := range newTable.Indexes {
			newIndex := &newTable.Indexes[i]
			// A trigram index over more than 32 columns cannot be built, so such
			// an index never had one to keep.
			if !newIndex.Search || newIndex.Trgm || len(newIndex.Fields) > 32 {
				continue
			}
			for _, oldIndex := range oldTable.Indexes {
				if oldIndex.Name == newIndex.Name && oldIndex.Search {
					newIndex.Trgm = true
					break
				}
			}
		}
	}
}

// withSamplePrincipal is expr with every principal marker replaced by a sample
// string.
func withSamplePrincipal(expr wire.FilterExpr) wire.FilterExpr {
	value := func(v wire.JSONValue) wire.JSONValue {
		if m, ok := v.(wire.Object); ok && len(m) == 1 && (m["$user"] != nil || m["$email"] != nil) {
			return wire.String("sample")
		}
		return v
	}
	switch e := expr.(type) {
	case wire.FilterEq:
		e.Value = value(e.Value)
		return e
	case wire.FilterNeq:
		e.Value = value(e.Value)
		return e
	case wire.FilterGt:
		e.Value = value(e.Value)
		return e
	case wire.FilterGte:
		e.Value = value(e.Value)
		return e
	case wire.FilterLt:
		e.Value = value(e.Value)
		return e
	case wire.FilterLte:
		e.Value = value(e.Value)
		return e
	case wire.FilterContains:
		e.Value = value(e.Value)
		return e
	case wire.FilterIn:
		values := make([]wire.JSONValue, len(e.Values))
		for i, v := range e.Values {
			values[i] = value(v)
		}
		e.Values = values
		return e
	case wire.FilterAnd:
		e.Exprs = withSamplePrincipals(e.Exprs)
		return e
	case wire.FilterOr:
		e.Exprs = withSamplePrincipals(e.Exprs)
		return e
	case wire.FilterNot:
		e.Expr = withSamplePrincipal(e.Expr)
		return e
	default:
		return expr
	}
}

func withSamplePrincipals(exprs []wire.FilterExpr) []wire.FilterExpr {
	out := make([]wire.FilterExpr, len(exprs))
	for i, e := range exprs {
		out[i] = withSamplePrincipal(e)
	}
	return out
}

// rejectUnfitAuthorize refuses an authorize rule that does not fit its field
// types, which would fail every user's scan. An index changes how a value is
// typed, so a table is skipped only when its rule and field types are unchanged
// and either its indexes are too or the rule already failed, so a schema already
// holding such a rule can re-push and add indexes.
func rejectUnfitAuthorize(old, next *SchemaDef) error {
	for name, table := range next.Tables {
		if table.Authorize == nil {
			continue
		}
		if old != nil {
			if prev, ok := old.Tables[name]; ok && reflect.DeepEqual(prev.Authorize, table.Authorize) &&
				reflect.DeepEqual(prev.Fields, table.Fields) &&
				(reflect.DeepEqual(prev.Indexes, table.Indexes) ||
					validateFilterExpr(withSamplePrincipal(prev.Authorize), prev) != nil) {
				continue
			}
		}
		if err := validateFilterExpr(withSamplePrincipal(table.Authorize), table); err != nil {
			message := err.Error()
			var rtErr *rtdberrors.RtDbError
			if errors.As(err, &rtErr) {
				message = rtErr.Message
			}
			return rtdberrors.New(rtdberrors.CodeBadRequest,
				"authorize on table '"+name+"' does not fit its fields: "+message)
		}
	}
	return nil
}

// rejectUnfitIndexWhere refuses a new index whose where does not fit its field
// types. An index the previous schema already has under that name is skipped, so
// a database holding such an index can re-push.
func rejectUnfitIndexWhere(old, next *SchemaDef) error {
	for name, table := range next.Tables {
		known := map[string]bool{}
		if old != nil {
			if prev, ok := old.Tables[name]; ok {
				for _, index := range prev.Indexes {
					known[index.Name] = true
				}
			}
		}
		for _, index := range table.Indexes {
			if index.WhereClause == nil || known[index.Name] {
				continue
			}
			if err := validateFilterExpr(index.WhereClause, table); err != nil {
				message := err.Error()
				var rtErr *rtdberrors.RtDbError
				if errors.As(err, &rtErr) {
					message = rtErr.Message
				}
				return rtdberrors.New(rtdberrors.CodeBadRequest,
					"where of index '"+index.Name+"' on table '"+name+"' does not fit its fields: "+message)
			}
		}
	}
	return nil
}

// detectDestructiveChanges rejects a second push that removes or retypes any
// existing table/field/index (server ddl.rs::detect_destructive_changes).
// Field types compare after stripping onDelete; a change is accepted only as
// a safe widening (isWideningOf): literal-union growth, or adding optional
// fields to a nested object shape.
func detectDestructiveChanges(oldSchema, newSchema *SchemaDef) error {
	for tableName, oldTable := range oldSchema.Tables {
		newTable, ok := newSchema.Tables[tableName]
		if !ok {
			return rtdberrors.New(rtdberrors.CodeBadRequest, "removed table '"+tableName+"'")
		}
		for fieldName, oldType := range oldTable.Fields {
			newType, ok := newTable.Fields[fieldName]
			if !ok {
				return rtdberrors.New(rtdberrors.CodeBadRequest,
					"removed field '"+tableName+"."+fieldName+"'")
			}
			changed := !stripOnDelete(newType).Equal(stripOnDelete(oldType))
			if changed && !isWideningOf(oldType, newType) {
				return rtdberrors.New(rtdberrors.CodeBadRequest,
					"changed type of field '"+tableName+"."+fieldName+"'")
			}
		}
		for _, oldIndex := range oldTable.Indexes {
			var newIndex *IndexDef
			for i := range newTable.Indexes {
				if newTable.Indexes[i].Name == oldIndex.Name {
					newIndex = &newTable.Indexes[i]
					break
				}
			}
			if newIndex == nil {
				return rtdberrors.New(rtdberrors.CodeBadRequest, "removed index '"+oldIndex.Name+"'")
			}
			if !equalStrings(newIndex.Fields, oldIndex.Fields) {
				return rtdberrors.New(rtdberrors.CodeBadRequest,
					"changed fields of index '"+oldIndex.Name+"'")
			}
			if newIndex.Search != oldIndex.Search {
				return rtdberrors.New(rtdberrors.CodeBadRequest,
					"changed kind of index '"+oldIndex.Name+"' (btree <-> search)")
			}
			if !equalVectorSpec(newIndex.Vector, oldIndex.Vector) {
				return rtdberrors.New(rtdberrors.CodeBadRequest,
					"changed vector spec of index '"+oldIndex.Name+"'")
			}
			if newIndex.Unique != oldIndex.Unique {
				return rtdberrors.New(rtdberrors.CodeBadRequest,
					"changed uniqueness of index '"+oldIndex.Name+"'")
			}
			if !jsonEq(whereToValue(newIndex.WhereClause), whereToValue(oldIndex.WhereClause)) {
				return rtdberrors.New(rtdberrors.CodeBadRequest,
					"changed partial predicate of index '"+oldIndex.Name+"'")
			}
			if !equalStrPtr(newIndex.Language, oldIndex.Language) {
				return rtdberrors.New(rtdberrors.CodeBadRequest,
					"changed language of search index '"+oldIndex.Name+"'")
			}
		}
	}
	return nil
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func equalStrPtr(a, b *string) bool {
	if (a == nil) != (b == nil) {
		return false
	}
	return a == nil || *a == *b
}

func equalVectorSpec(a, b *VectorIndexSpec) bool {
	if (a == nil) != (b == nil) {
		return false
	}
	if a == nil {
		return true
	}
	return a.Dimensions == b.Dimensions && a.Metric == b.Metric &&
		equalStrings(a.FilterFields, b.FilterFields)
}

// whereToValue renders a where predicate to a comparable value (nil when
// absent). Filter equality is by structural JSON form.
func whereToValue(f wire.FilterExpr) wire.JSONValue {
	if f == nil {
		return nil
	}
	v, err := filterToJSONValue(f)
	if err != nil {
		return nil
	}
	return v
}

func filterToJSONValue(f wire.FilterExpr) (wire.JSONValue, error) {
	b, err := json.Marshal(f)
	if err != nil {
		return nil, err
	}
	return wire.UnmarshalJSON(b)
}

func valueExprToJSONValue(v wire.ValueExpr) (wire.JSONValue, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return wire.UnmarshalJSON(b)
}

// validateFieldStructure holds the structure rules of server
// schema::validate_field_type: no optional directly in optional and no union
// without variants, at any depth.
func validateFieldStructure(ty FieldType) error {
	switch ty.Kind {
	case "optional":
		if ty.Inner != nil && ty.Inner.Kind == "optional" {
			return rtdberrors.New(rtdberrors.CodeSchemaViolation,
				"optional cannot directly wrap another optional")
		}
	case "union":
		if len(ty.Variants) == 0 {
			return rtdberrors.New(rtdberrors.CodeSchemaViolation,
				"union must have at least one variant")
		}
	}
	// Inner also carries an array's element and a record's value.
	if ty.Inner != nil {
		if err := validateFieldStructure(*ty.Inner); err != nil {
			return err
		}
	}
	for _, v := range ty.Variants {
		if err := validateFieldStructure(v); err != nil {
			return err
		}
	}
	for _, v := range ty.Fields {
		if err := validateFieldStructure(v); err != nil {
			return err
		}
	}
	return nil
}

// validateSchema is the push-time schema validation — the TTL,
// updatedAtField, autoIncrementField, and index-field rules of server
// schema::validate. Deliberately a subset (identifier formats,
// owner/collaborators fields, and defaults shapes stay server-side); computed
// validation and onDelete have their own passes.
func validateSchema(schema *SchemaDef) error {
	for tableName, table := range schema.Tables {
		if table.Authorize != nil {
			if err := rejectRelativeTimeFilter(table.Authorize, rtdberrors.CodeSchemaViolation,
				"olderThan filter is only allowed in patchByQuery/deleteByQuery filters"); err != nil {
				return err
			}
		}
		for _, fty := range table.Fields {
			if err := validateFieldStructure(fty); err != nil {
				return err
			}
		}
		indexNames := map[string]bool{}
		for _, index := range table.Indexes {
			if indexNames[strings.ToLower(index.Name)] {
				return rtdberrors.New(rtdberrors.CodeSchemaViolation,
					"table '"+tableName+"' has duplicate index name '"+index.Name+"' (case-insensitive)")
			}
			indexNames[strings.ToLower(index.Name)] = true
			if len(index.Fields) == 0 {
				return rtdberrors.New(rtdberrors.CodeSchemaViolation,
					"index '"+index.Name+"' on table '"+tableName+"' has no fields")
			}
			if index.WhereClause != nil {
				if err := rejectRelativeTimeFilter(index.WhereClause, rtdberrors.CodeBadRequest,
					"olderThan filter is not allowed in a partial-index predicate"); err != nil {
					return err
				}
			}
			if index.WhereClause != nil {
				unknown := ""
				walkFilterExprFieldNames(index.WhereClause, func(name string) {
					if _, ok := table.Fields[name]; !ok && unknown == "" {
						unknown = name
					}
				})
				if unknown != "" {
					return rtdberrors.New(rtdberrors.CodeBadRequest,
						"filter references unknown field '"+unknown+"'")
				}
			}
			if index.Vector != nil {
				if index.Vector.Dimensions > 2000 {
					return rtdberrors.New(rtdberrors.CodeSchemaViolation,
						"index '"+index.Name+"': a vector index supports at most 2000 dimensions")
				}
				continue
			}
			// Server validate_indexes: Postgres takes 32 index columns, and a
			// non-unique btree also carries created_at.
			limit := 31
			if index.Unique || index.Search {
				limit = 32
			}
			if (!index.Search || index.Trgm) && len(index.Fields) > limit {
				return rtdberrors.New(rtdberrors.CodeSchemaViolation,
					"index '"+index.Name+"': at most "+formatI64(int64(limit))+" fields")
			}
			seenFields := map[string]bool{}
			for _, fieldName := range index.Fields {
				if seenFields[fieldName] {
					return rtdberrors.New(rtdberrors.CodeSchemaViolation,
						"index '"+index.Name+"' on table '"+tableName+"' has duplicate field '"+fieldName+"'")
				}
				seenFields[fieldName] = true
				fty, declared := table.Fields[fieldName]
				if !declared {
					return rtdberrors.New(rtdberrors.CodeSchemaViolation,
						"index '"+index.Name+"' on table '"+tableName+"' references unknown field '"+fieldName+"'")
				}
				pg, err := indexColumnType(fty)
				if err != nil {
					return err
				}
				if index.Search && pg.Pg != PgText {
					return rtdberrors.New(rtdberrors.CodeSchemaViolation,
						"search index '"+index.Name+"' on table '"+tableName+"' has non-text field '"+fieldName+"'")
				}
			}
		}
		// Server validate_column_count: Postgres takes at most 1600 table columns,
		// the four fixed ones, deleted_at under soft delete, one per indexed field
		// (a vector index's filter fields) and one generated column per search or
		// vector index.
		indexedFields := map[string]bool{}
		generated := 0
		for _, index := range table.Indexes {
			if index.Vector != nil {
				for _, ff := range index.Vector.FilterFields {
					indexedFields[ff] = true
				}
			} else {
				for _, f := range index.Fields {
					indexedFields[f] = true
				}
			}
			if index.Search || index.Vector != nil {
				generated++
			}
		}
		columns := 4 + len(indexedFields) + generated
		if table.SoftDelete {
			columns++
		}
		if columns > maxTableColumns {
			return rtdberrors.New(rtdberrors.CodeSchemaViolation,
				"table '"+tableName+"': at most "+formatI64(maxTableColumns)+" columns (counted "+formatI64(int64(columns))+")")
		}
		if table.TTL != nil {
			if err := validateTTL(table); err != nil {
				return err
			}
		}
		if table.UpdatedAtField != nil {
			if err := validateUpdatedAtField(table); err != nil {
				return err
			}
		}
		if table.AutoIncrementField != nil {
			if err := validateAutoIncrementField(table); err != nil {
				return err
			}
		}
		if err := validateComputedTable(table, tableName); err != nil {
			return err
		}
		if err := validateConstraintsTable(table, tableName); err != nil {
			return err
		}
	}
	return nil
}

// validateConstraintsTable is the push-time constraint validation — the port
// of server schema::validate's validate_constraints. Rules: each key names a
// declared field; `min`/`max` sit only on number/int64 (integer bounds on
// int64); `minLength`/`maxLength`/`pattern` only on string; bounds don't
// cross; `pattern` must compile under Go's regexp (RE2, the same
// non-backtracking lineage as the server's Rust regex crate; Unicode classes
// and inline flags can still differ between the two). Violations are SCHEMA_VIOLATION naming the
// field, matching the server's typed push error. Also re-runs on a
// migration's derived schema via validateSchema (the changeType
// re-validation path).
func validateConstraintsTable(table *TableDef, tableName string) error {
	for field, fc := range table.Constraints {
		violate := func(detail string) error {
			return rtdberrors.New(rtdberrors.CodeSchemaViolation,
				"constraints on field '"+field+"': "+detail)
		}
		fty, declared := table.Fields[field]
		if !declared {
			return rtdberrors.New(rtdberrors.CodeSchemaViolation,
				"constraints key '"+field+"' is not a declared field of table '"+tableName+"'")
		}
		for fty.Kind == "optional" && fty.Inner != nil {
			fty = *fty.Inner
		}
		if fc.Min != nil || fc.Max != nil {
			if fty.Kind != "number" && fty.Kind != "int64" {
				return violate("'min'/'max' is legal only on number/int64 fields")
			}
			if fty.Kind == "int64" {
				for _, b := range []*wire.Number{fc.Min, fc.Max} {
					if b != nil {
						if _, err := jsonNumberI64(*b); err != nil {
							return violate("'min'/'max' bound must be an integer on an int64 field")
						}
					}
				}
			}
		}
		if (fc.MinLength != nil || fc.MaxLength != nil || fc.Pattern != nil) && fty.Kind != "string" {
			return violate("'minLength'/'maxLength'/'pattern' is legal only on string fields")
		}
		if fc.Min != nil && fc.Max != nil {
			if mn := jsonNumberF64(*fc.Min); mn > jsonNumberF64(*fc.Max) {
				return violate("'min' exceeds 'max'")
			}
		}
		if fc.MinLength != nil && fc.MaxLength != nil && *fc.MinLength > *fc.MaxLength {
			return violate("'minLength' exceeds 'maxLength'")
		}
		if fc.Pattern != nil {
			if _, err := regexp.Compile(*fc.Pattern); err != nil {
				return violate("invalid pattern: '" + *fc.Pattern + "'")
			}
		}
	}
	return nil
}

func validateTTL(table *TableDef) error {
	ttl := table.TTL
	fty, declared := table.Fields[ttl.Field]
	if !declared {
		return rtdberrors.New(rtdberrors.CodeSchemaViolation,
			"ttl.field '"+ttl.Field+"' is not a declared field")
	}
	if fty.Kind != "number" && fty.Kind != "int64" {
		return rtdberrors.New(rtdberrors.CodeSchemaViolation,
			"ttl.field '"+ttl.Field+"' must be a number or bigint field")
	}
	hasTTLIndex := false
	for _, index := range table.Indexes {
		if !index.Search && index.Vector == nil && !index.Unique && index.WhereClause == nil &&
			len(index.Fields) == 1 && index.Fields[0] == ttl.Field {
			hasTTLIndex = true
			break
		}
	}
	if !hasTTLIndex {
		return rtdberrors.New(rtdberrors.CodeSchemaViolation,
			"ttl.field '"+ttl.Field+"' requires a single-field, non-unique, non-partial btree index on it")
	}
	if ttl.DefaultDurationMs != nil && *ttl.DefaultDurationMs <= 0 {
		return rtdberrors.New(rtdberrors.CodeSchemaViolation,
			"ttl.defaultDurationMs must be greater than 0")
	}
	return nil
}

func validateUpdatedAtField(table *TableDef) error {
	field := *table.UpdatedAtField
	fty, declared := table.Fields[field]
	if !declared {
		return rtdberrors.New(rtdberrors.CodeSchemaViolation,
			"updatedAtField '"+field+"' is not a declared field")
	}
	if fty.Kind != "number" && fty.Kind != "int64" {
		return rtdberrors.New(rtdberrors.CodeSchemaViolation,
			"updatedAtField '"+field+"' must be a number or bigint field")
	}
	if table.TTL != nil && table.TTL.Field == field {
		return rtdberrors.New(rtdberrors.CodeSchemaViolation,
			"updatedAtField '"+field+"' must differ from ttl.field (both "+
				"stamps write unconditionally; a shared field would drop the expiry)")
	}
	return nil
}

func validateAutoIncrementField(table *TableDef) error {
	field := *table.AutoIncrementField
	fty, declared := table.Fields[field]
	if !declared {
		return rtdberrors.New(rtdberrors.CodeSchemaViolation,
			"autoIncrementField '"+field+"' is not a declared field")
	}
	if fty.Kind != "int64" {
		return rtdberrors.New(rtdberrors.CodeSchemaViolation,
			"autoIncrementField '"+field+"' must be an int64 field")
	}
	if table.TTL != nil && table.TTL.Field == field {
		return rtdberrors.New(rtdberrors.CodeSchemaViolation,
			"autoIncrementField '"+field+"' must differ from ttl.field "+
				"(the ttl reaper would delete counter rows)")
	}
	if table.UpdatedAtField != nil && *table.UpdatedAtField == field {
		return rtdberrors.New(rtdberrors.CodeSchemaViolation,
			"autoIncrementField '"+field+"' must differ from updatedAtField "+
				"(the timestamp would overwrite the counter on every write)")
	}
	return nil
}

// validateOnDelete validates onDelete declarations at push time (server
// schema::validate_on_delete, FM-33): an action is legal only on a top-level
// id field (or one optional wrapping it — required for setNull); the
// referencing field needs a single-field, non-unique, non-partial btree
// index; and the referenced table must exist.
func validateOnDelete(schema *SchemaDef) error {
	for tableName, table := range schema.Tables {
		for fieldName, fieldTy := range table.Fields {
			declaration := onDeleteDeclaration(fieldTy)
			if declaration == nil {
				if fieldHasNestedOnDelete(fieldTy) {
					return rtdberrors.New(rtdberrors.CodeSchemaViolation,
						"field '"+fieldName+"' on table '"+tableName+"': onDelete is "+
							"legal only on a top-level id or optional-id field")
				}
				continue
			}
			if declaration.action == OnDeleteSetNull && fieldTy.Kind != "optional" {
				return rtdberrors.New(rtdberrors.CodeSchemaViolation,
					"onDelete 'setNull' requires the id field to be optional")
			}
			hasIndex := false
			for _, index := range table.Indexes {
				if !index.Search && index.Vector == nil && !index.Unique && index.WhereClause == nil &&
					len(index.Fields) == 1 && index.Fields[0] == fieldName {
					hasIndex = true
					break
				}
			}
			if !hasIndex {
				return rtdberrors.New(rtdberrors.CodeSchemaViolation,
					"onDelete field '"+fieldName+"' on table '"+tableName+"' requires a "+
						"single-field, non-unique, non-partial btree index on it")
			}
		}
	}
	for tableName, table := range schema.Tables {
		for fieldName, fieldTy := range table.Fields {
			declaration := onDeleteDeclaration(fieldTy)
			if declaration == nil {
				continue
			}
			if _, ok := schema.Tables[declaration.table]; !ok {
				return rtdberrors.New(rtdberrors.CodeSchemaViolation,
					"onDelete field '"+fieldName+"' on table '"+tableName+"' references "+
						"unknown table '"+declaration.table+"'")
			}
		}
	}
	return nil
}

type onDeleteDecl struct {
	table  string
	action OnDeleteAction
}

// onDeleteDeclaration extracts the top-level id declaration under ty (an
// optional wrapper unwraps) when it carries an onDelete action.
func onDeleteDeclaration(ty FieldType) *onDeleteDecl {
	inner := ty
	if inner.Kind == "optional" && inner.Inner != nil {
		inner = *inner.Inner
	}
	if inner.Kind == "id" && inner.OnDelete != nil {
		return &onDeleteDecl{table: inner.Table, action: *inner.OnDelete}
	}
	return nil
}

// fieldHasNestedOnDelete reports whether an id field carrying onDelete
// appears anywhere in ty at any nesting depth.
func fieldHasNestedOnDelete(ty FieldType) bool {
	switch ty.Kind {
	case "id":
		return ty.OnDelete != nil
	case "optional", "array", "record":
		return ty.Inner != nil && fieldHasNestedOnDelete(*ty.Inner)
	case "union":
		for _, v := range ty.Variants {
			if fieldHasNestedOnDelete(v) {
				return true
			}
		}
		return false
	case "object":
		for _, v := range ty.Fields {
			if fieldHasNestedOnDelete(v) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

// onDeleteRef returns the onDelete action ty declares against parentTable —
// only a top-level id (or one optional wrapping it) can carry one.
func onDeleteRef(ty FieldType, parentTable string) (OnDeleteAction, bool) {
	if ty.Kind == "id" && ty.Table == parentTable && ty.OnDelete != nil {
		return *ty.OnDelete, true
	}
	if ty.Kind == "optional" && ty.Inner != nil {
		return onDeleteRef(*ty.Inner, parentTable)
	}
	return "", false
}

// hasOnDeleteChildren reports whether ANY table declares an onDelete field
// referencing parent (the TTL reaper's bulk-vs-cascade branch).
func hasOnDeleteChildren(schema *SchemaDef, parent string) bool {
	for _, table := range schema.Tables {
		for _, ty := range table.Fields {
			if _, ok := onDeleteRef(ty, parent); ok {
				return true
			}
		}
	}
	return false
}

// computedStaticKind is the statically-known result kind of a ValueExpr for
// the computed-field push check (server StaticKind); nil means it varies by
// input.
type computedStaticKind int

const (
	kindString computedStaticKind = iota
	kindNumber
	kindInt64
	kindBoolean
)

func (k computedStaticKind) sample() wire.JSONValue {
	switch k {
	case kindString:
		return wire.String("s")
	case kindNumber:
		return wire.Number("1")
	case kindInt64:
		return wire.String("42")
	default:
		return wire.Bool(true)
	}
}

func (k computedStaticKind) name() string {
	switch k {
	case kindString:
		return "a string"
	case kindNumber:
		return "a number"
	case kindInt64:
		return "an int64"
	default:
		return "a boolean"
	}
}

func inferStaticKind(ve wire.ValueExpr) *computedStaticKind {
	var k computedStaticKind
	switch e := ve.(type) {
	case wire.ValueField, wire.ValueCoalesce, wire.ValueCase:
		return nil
	case wire.ValueLiteral:
		switch e.Value.(type) {
		case wire.String:
			k = kindString
		case wire.Number:
			k = kindNumber
		case wire.Bool:
			k = kindBoolean
		default:
			return nil
		}
	case wire.ValueConcat, wire.ValueLower, wire.ValueUpper, wire.ValueTrim:
		k = kindString
	case wire.ValueAdd, wire.ValueSub, wire.ValueMul, wire.ValueDiv, wire.ValueNow:
		k = kindNumber
	case wire.ValueCast:
		switch e.To {
		case wire.CastToString:
			k = kindString
		case wire.CastToNumber:
			k = kindNumber
		case wire.CastToInt64:
			// RT-164: toInt64 exists precisely to fill int64 fields — its
			// runtime result feeds cast_to_int64, a JSON integer — so it
			// classifies as the Int64 kind (NOT Number, which no int64 field
			// accepts).
			k = kindInt64
		default:
			k = kindBoolean
		}
	default:
		return nil
	}
	return &k
}

func isPrincipalMarker(value wire.JSONValue) bool {
	obj, ok := value.(wire.Object)
	if !ok || len(obj) != 1 {
		return false
	}
	if b, ok := obj["$user"].(wire.Bool); ok && bool(b) {
		return true
	}
	if b, ok := obj["$email"].(wire.Bool); ok && bool(b) {
		return true
	}
	return false
}

// rejectRelativeTimeFilter rejects the execution-time-relative olderThan leaf
// anywhere in expr (the allow_relative_time = false mode of the server's
// validate_filter_expr_fields at its push-time call sites).
func rejectRelativeTimeFilter(expr wire.FilterExpr, code rtdberrors.ErrorCode, message string) error {
	found := false
	var walk func(wire.FilterExpr)
	walk = func(e wire.FilterExpr) {
		if found {
			return
		}
		switch t := e.(type) {
		case wire.FilterAnd:
			for _, sub := range t.Exprs {
				walk(sub)
			}
		case wire.FilterOr:
			for _, sub := range t.Exprs {
				walk(sub)
			}
		case wire.FilterNot:
			walk(t.Expr)
		case wire.FilterOlderThan:
			found = true
		}
	}
	walk(expr)
	if found {
		return rtdberrors.New(code, message)
	}
	return nil
}

// validateComputedCaseWhens walks a computed expression's case nodes
// rejecting principal markers and olderThan in every when filter; branch
// bodies recurse so a nested case is covered.
func validateComputedCaseWhens(ve wire.ValueExpr) error {
	switch e := ve.(type) {
	case wire.ValueCase:
		for _, cw := range e.Whens {
			if err := rejectPrincipalMarkers(cw.When); err != nil {
				return err
			}
			if err := rejectRelativeTimeFilter(cw.When, rtdberrors.CodeBadRequest,
				"olderThan filter is only allowed in patchByQuery/deleteByQuery filters"); err != nil {
				return err
			}
			if err := validateComputedCaseWhens(cw.Then); err != nil {
				return err
			}
		}
		return validateComputedCaseWhens(e.Otherwise)
	case wire.ValueConcat:
		for _, part := range e.Parts {
			if err := validateComputedCaseWhens(part); err != nil {
				return err
			}
		}
	case wire.ValueCoalesce:
		for _, part := range e.Parts {
			if err := validateComputedCaseWhens(part); err != nil {
				return err
			}
		}
	case wire.ValueAdd:
		return bothComputedWhens(e.Left, e.Right)
	case wire.ValueSub:
		return bothComputedWhens(e.Left, e.Right)
	case wire.ValueMul:
		return bothComputedWhens(e.Left, e.Right)
	case wire.ValueDiv:
		return bothComputedWhens(e.Left, e.Right)
	case wire.ValueLower:
		return validateComputedCaseWhens(e.Value)
	case wire.ValueUpper:
		return validateComputedCaseWhens(e.Value)
	case wire.ValueTrim:
		return validateComputedCaseWhens(e.Value)
	case wire.ValueCast:
		return validateComputedCaseWhens(e.Value)
	}
	return nil
}

func bothComputedWhens(l, r wire.ValueExpr) error {
	if err := validateComputedCaseWhens(l); err != nil {
		return err
	}
	return validateComputedCaseWhens(r)
}

// rejectPrincipalMarkers rejects a principal marker in any leaf VALUE
// position of a filter.
func rejectPrincipalMarkers(expr wire.FilterExpr) error {
	markerMsg := "principal markers ({\"$user\":true}/{\"$email\":true}) are not " +
		"allowed in client filters (field '"
	switch e := expr.(type) {
	case wire.FilterEq, wire.FilterNeq, wire.FilterGt, wire.FilterGte, wire.FilterLt, wire.FilterLte, wire.FilterContains:
		field, value := leafField(expr)
		if field == "" {
			if c, ok := expr.(wire.FilterContains); ok {
				field, value = c.Field, c.Value
			}
		}
		if isPrincipalMarker(value) {
			return rtdberrors.New(rtdberrors.CodeBadRequest, markerMsg+field+"')")
		}
	case wire.FilterIn:
		for _, value := range e.Values {
			if isPrincipalMarker(value) {
				return rtdberrors.New(rtdberrors.CodeBadRequest, markerMsg+e.Field+"')")
			}
		}
	case wire.FilterAnd:
		for _, sub := range e.Exprs {
			if err := rejectPrincipalMarkers(sub); err != nil {
				return err
			}
		}
	case wire.FilterOr:
		for _, sub := range e.Exprs {
			if err := rejectPrincipalMarkers(sub); err != nil {
				return err
			}
		}
	case wire.FilterNot:
		return rejectPrincipalMarkers(e.Expr)
	}
	return nil
}

// walkValueExprFields visits every field name a ValueExpr reads: each field
// node, every case branch's then/otherwise, and every filter field inside
// case whens (server value_expr::walk_value_expr_fields).
func walkValueExprFields(ve wire.ValueExpr, visit func(string)) {
	switch e := ve.(type) {
	case wire.ValueField:
		visit(e.Field)
	case wire.ValueLiteral, wire.ValueNow:
	case wire.ValueConcat:
		for _, part := range e.Parts {
			walkValueExprFields(part, visit)
		}
	case wire.ValueCoalesce:
		for _, part := range e.Parts {
			walkValueExprFields(part, visit)
		}
	case wire.ValueAdd:
		walkValueExprFields(e.Left, visit)
		walkValueExprFields(e.Right, visit)
	case wire.ValueSub:
		walkValueExprFields(e.Left, visit)
		walkValueExprFields(e.Right, visit)
	case wire.ValueMul:
		walkValueExprFields(e.Left, visit)
		walkValueExprFields(e.Right, visit)
	case wire.ValueDiv:
		walkValueExprFields(e.Left, visit)
		walkValueExprFields(e.Right, visit)
	case wire.ValueLower:
		walkValueExprFields(e.Value, visit)
	case wire.ValueUpper:
		walkValueExprFields(e.Value, visit)
	case wire.ValueTrim:
		walkValueExprFields(e.Value, visit)
	case wire.ValueCast:
		walkValueExprFields(e.Value, visit)
	case wire.ValueCase:
		for _, cw := range e.Whens {
			walkFilterExprFieldNames(cw.When, visit)
			walkValueExprFields(cw.Then, visit)
		}
		walkValueExprFields(e.Otherwise, visit)
	}
}

// validateComputedTable is the computed-field push validation (server
// schema::TableDef::validate_computed, ENH-028). BAD_REQUEST on every rule,
// matching the server (the corpus pushError cases pin the code).
func validateComputedTable(table *TableDef, tableName string) error {
	for field, expr := range table.Computed {
		if _, declared := table.Fields[field]; !declared {
			return rtdberrors.New(rtdberrors.CodeBadRequest,
				"computed field '"+tableName+"."+field+"' is not a declared field")
		}
		if table.OwnerField != nil && *table.OwnerField == field {
			return rtdberrors.New(rtdberrors.CodeBadRequest,
				"computed field '"+tableName+"."+field+"' must not be the table's ownerField")
		}
		if table.CollaboratorsField != nil && *table.CollaboratorsField == field {
			return rtdberrors.New(rtdberrors.CodeBadRequest,
				"computed field '"+tableName+"."+field+"' must not be the table's collaboratorsField")
		}
		if table.AutoIncrementField != nil && *table.AutoIncrementField == field {
			return rtdberrors.New(rtdberrors.CodeBadRequest,
				"computed field '"+tableName+"."+field+"' must not be the table's autoIncrementField")
		}
		var offender string
		walkValueExprFields(expr, func(referenced string) {
			if offender != "" {
				return
			}
			if _, declared := table.Fields[referenced]; !declared {
				offender = "computed field '" + tableName + "." + field + "' references undeclared field '" + referenced + "'"
			} else if _, computed := table.Computed[referenced]; computed {
				offender = "computed field '" + tableName + "." + field + "' references computed field '" +
					referenced + "' (computed fields may not reference each other)"
			}
		})
		if offender != "" {
			return rtdberrors.New(rtdberrors.CodeBadRequest, offender)
		}
		if err := validateComputedCaseWhens(expr); err != nil {
			return err
		}
		if kind := inferStaticKind(expr); kind != nil {
			declared, declaredOK := table.Fields[field]
			if !declaredOK {
				continue
			}
			inner := declared
			for inner.Kind == "optional" && inner.Inner != nil {
				inner = *inner.Inner
			}
			accepts := validateValue(declared, kind.sample()) ||
				(inner.Kind == "int64" && *kind == kindString)
			if !accepts {
				return rtdberrors.New(rtdberrors.CodeBadRequest,
					"computed field '"+tableName+"."+field+"' produces "+kind.name()+
						", which the field type does not accept")
			}
		}
	}
	if table.Authorize != nil {
		var offender string
		walkFilterExprFieldNames(table.Authorize, func(referenced string) {
			if offender == "" {
				if _, computed := table.Computed[referenced]; computed {
					offender = referenced
				}
			}
		})
		if offender != "" {
			return rtdberrors.New(rtdberrors.CodeBadRequest,
				"computed field '"+tableName+"."+offender+"' must not be referenced by "+
					"the table's authorize predicate (authorize predicates may not "+
					"reference computed fields)")
		}
	}
	return nil
}

// validateComputed validates every table's computed map — also called by the
// engine's migrate after directive folding so a changeType that invalidates a
// computed entry fails at plan time.
func validateComputed(schema *SchemaDef) error {
	for tableName, table := range schema.Tables {
		if err := validateComputedTable(table, tableName); err != nil {
			return err
		}
	}
	return nil
}
