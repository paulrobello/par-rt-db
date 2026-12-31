//! Migration planning (QA-003 split): the pure, no-DB half — validating a
//! directive batch against the current schema and folding it into the derived
//! post-migration `SchemaDef`. Rejects missing sources, taken targets, invalid
//! casts, and expressions referencing undeclared fields. The async DB-applier
//! half lives in `super::apply`.

use crate::error::RtDbError;
use crate::schema::{
    FieldType, MAX_FIELD_NAME_LEN, MAX_INDEX_NAME_LEN, MAX_TABLE_NAME_LEN, SchemaDef, TableDef,
    TableDefExt, check_constraints_for_field, is_valid_identifier, validate_constraints_entry,
    validate_value,
};

use crate::auth::PrincipalCtx;
use crate::query::{Query, compile_filter_literal, compile_query};
use crate::value_expr::{Cast, ValueExpr};

use super::index::indexes_reading;
use super::{CondSource, Directive, ExprSource};

/// Validates `directives` against `old`, folding each into a working copy of
/// the schema in order, and returns the derived resulting `SchemaDef`. Pure
/// (no DB). Rejects: missing source table/field/index; a rename/changeType
/// target that already exists or is produced by an earlier directive; a cast
/// invalid for the old→new type pair; an `evalExpr` whose `set` field is not a
/// valid identifier, or that targets a missing table. `evalExpr`'s `expr`/`where`
/// SQL text is intentionally NOT parsed here — a denylist over SQL text cannot
/// be made sound, so containment is enforced structurally elsewhere: at the
/// admin gate (`admin_migrate` admits a legacy `evalExpr` only to the root
/// admin_key holder, not to delegated/OAuth-allowlist admins) and, at apply
/// time, by the database-role check in `apply_eval_expr` (IMP-001).
pub fn plan_migration(old: &SchemaDef, directives: &[Directive]) -> Result<SchemaDef, RtDbError> {
    let mut schema = old.clone();
    for d in directives {
        validate_one(&mut schema, d)?;
    }
    // Directive folding must not be able to invalidate a computed entry —
    // e.g. `changeType` retyping a computed field so its expression's static
    // kind no longer fits. Re-validate the derived maps here (pure) so the
    // plan fails before any DB work; the committer's `derived.validate()`
    // backstop covers the same rules through `validate_structure`.
    crate::schema::validate_computed(&schema)?;
    // Same discipline for the constraints maps: directive folding must not be
    // able to invalidate an entry (a backstop — each applicable rule already
    // fires in the per-directive planners above).
    for (table_name, table_def) in &schema.tables {
        table_def.validate_constraints(table_name)?;
    }
    Ok(schema)
}

pub(super) fn validate_one(schema: &mut SchemaDef, d: &Directive) -> Result<(), RtDbError> {
    match d {
        Directive::RenameField { table, from, to } => plan_rename_field(schema, table, from, to),
        Directive::RenameTable { from, to } => plan_rename_table(schema, from, to),
        Directive::ChangeType {
            table,
            field,
            to: new_ty,
            cast,
            default,
        } => plan_change_type(schema, table, field, new_ty, *cast, default.as_ref()),
        Directive::DropField { table, field } => plan_drop_field(schema, table, field),
        Directive::DropTable { name } => plan_drop_table(schema, name),
        Directive::DropIndex { table, name } => plan_drop_index(schema, table, name),
        Directive::SetDefault {
            table,
            field,
            value,
        } => plan_set_default(schema, table, field, value),
        Directive::EvalExpr {
            table,
            set,
            expr,
            where_clause,
        } => plan_eval_expr(schema, table, set, expr, where_clause.as_ref()),
    }
}

/// Rewrite every reference to field `from` on `table` to `to`, in place. This
/// is the single chokepoint for the "reference" half of a field rename — the
/// `fields` map key move and the `computed`/`defaults` map key moves are the
/// *declaration* half and stay in `plan_rename_field` alongside it. Every
/// other name-bearing surface on `TableDef` that can name a field goes here:
/// index field lists, vector `filterFields` and partial-index predicates,
/// `ownerField`, `collaboratorsField`, `autoIncrementField`,
/// `updatedAtField`, `ttl.field`, the `authorize` predicate, and every
/// `computed` expression's `Field` references (including `Case.whens`
/// predicates). Enumerated directly from the `TableDef` struct in
/// `schema.rs` — if a new name-bearing field is added there, add its rewrite
/// here too.
fn rename_field_refs(table: &mut TableDef, from: &str, to: &str) {
    for ix in table.indexes.iter_mut() {
        let filter_fields = ix
            .vector
            .iter_mut()
            .flat_map(|v| v.filter_fields.iter_mut());
        for f in ix.fields.iter_mut().chain(filter_fields) {
            if f == from {
                *f = to.to_string();
            }
        }
        if let Some(pred) = ix.r#where.as_mut() {
            rename_filter_fields(pred, from, to);
        }
    }
    if table.owner_field.as_deref() == Some(from) {
        table.owner_field = Some(to.to_string());
    }
    if table.collaborators_field.as_deref() == Some(from) {
        table.collaborators_field = Some(to.to_string());
    }
    if table.auto_increment_field.as_deref() == Some(from) {
        table.auto_increment_field = Some(to.to_string());
    }
    if table.updated_at_field.as_deref() == Some(from) {
        table.updated_at_field = Some(to.to_string());
    }
    if let Some(ttl) = table.ttl.as_mut()
        && ttl.field == from
    {
        ttl.field = to.to_string();
    }
    if let Some(expr) = table.authorize.as_mut() {
        rename_filter_fields(expr, from, to);
    }
    for expr in table.computed.values_mut() {
        rename_value_expr_fields(expr, from, to);
    }
}

fn plan_rename_field(
    schema: &mut SchemaDef,
    table: &str,
    from: &str,
    to: &str,
) -> Result<(), RtDbError> {
    let t = table_mut(schema, table)?;
    // Physical names are lowercased, so a case-only twin is the same column.
    if t.fields.contains_key(to)
        || t.fields
            .keys()
            .any(|f| f != from && f.eq_ignore_ascii_case(to))
    {
        return Err(RtDbError::bad_request(format!(
            "rename target '{table}.{to}' already exists"
        )));
    }
    let ft = t.fields.remove(from).ok_or_else(|| {
        RtDbError::bad_request(format!("renamed field '{table}.{from}' does not exist"))
    })?;
    t.fields.insert(to.to_string(), ft);
    // ENH-028: the computed map follows the rename the way `defaults` does —
    // an entry KEYED on the renamed field moves to the new name (its declared
    // field moved; leaving it keyed on `from` would fail `validate_computed`'s
    // declared-field rule on the derived schema). Input values are unchanged
    // by the rename, so stored computed values stay correct; the next write
    // re-stamps.
    if let Some(expr) = t.computed.remove(from) {
        t.computed.insert(to.to_string(), expr);
    }
    if let Some(value) = t.defaults.remove(from) {
        t.defaults.insert(to.to_string(), value);
    }
    // The constraints map follows the rename the same way `defaults` does:
    // an entry KEYED on the renamed field moves to the new name.
    if let Some(fc) = t.constraints.remove(from) {
        t.constraints.insert(to.to_string(), fc);
    }
    if let Some(text) = t.field_descriptions.remove(from) {
        t.field_descriptions.insert(to.to_string(), text);
    }
    rename_field_refs(t, from, to);
    Ok(())
}

fn plan_rename_table(schema: &mut SchemaDef, from: &str, to: &str) -> Result<(), RtDbError> {
    if schema.tables.contains_key(to)
        || schema
            .tables
            .keys()
            .any(|t| t != from && t.eq_ignore_ascii_case(to))
    {
        return Err(RtDbError::bad_request(format!(
            "rename target table '{to}' already exists"
        )));
    }
    let mut def = schema
        .tables
        .remove(from)
        .ok_or_else(|| RtDbError::bad_request(format!("renamed table '{from}' does not exist")))?;
    // Id references to `from` follow the rename, the renamed table's own
    // (no longer in the map) included.
    for t in schema.tables.values_mut().chain(std::iter::once(&mut def)) {
        for ft in t.fields.values_mut() {
            par_rt_db_core::engine::rename_id_table(ft, from, to);
        }
    }
    schema.tables.insert(to.to_string(), def);
    Ok(())
}

fn plan_change_type(
    schema: &mut SchemaDef,
    table: &str,
    field: &str,
    new_ty: &FieldType,
    cast: Cast,
    default: Option<&serde_json::Value>,
) -> Result<(), RtDbError> {
    let t = table_mut(schema, table)?;
    let old_ty = t.fields.get(field).ok_or_else(|| {
        RtDbError::bad_request(format!("changed field '{table}.{field}' does not exist"))
    })?;
    if matches!(old_ty, FieldType::Optional { .. }) && !matches!(new_ty, FieldType::Optional { .. })
    {
        return Err(RtDbError::bad_request(format!(
            "changeType for {table}.{field} requires an optional target for an optional source"
        )));
    }
    if !cast_valid_for(cast, old_ty) {
        return Err(RtDbError::bad_request(format!(
            "cast {} is not valid for {table}.{field}",
            cast_name(cast)
        )));
    }
    if default.is_some() && t.computed.contains_key(field) {
        return Err(RtDbError::bad_request(format!(
            "changeType default target '{table}.{field}' is a computed field"
        )));
    }
    t.fields.insert(field.to_string(), new_ty.clone());
    // A default was validated against the OLD type; the retyped field may no
    // longer accept it, so the entry goes rather than risking a
    // push-time-invalid derived schema (re-declare it on a later push).
    t.defaults.remove(field);
    // Constraints re-validation: the entry (if any) must still apply to the
    // NEW type — a `changeType` that would leave `min` on a string field, or
    // a `pattern` on a number, is rejected here at plan time with the same
    // typed error the push path produces.
    if let Some(fc) = t.constraints.get(field) {
        validate_constraints_entry(field, new_ty, fc)?;
    }
    check_predicates_fit(t, table, field)?;
    let authorize_reads = t
        .authorize
        .as_ref()
        .is_some_and(|expr| filter_expr_references_field(expr, field));
    if authorize_reads {
        check_authorize_fits(schema, table, field)?;
    }
    Ok(())
}

/// A user scan compiles `authorize` against the field types, so a literal or
/// marker that no longer fits would turn every scan into a 400. A sample user
/// stands in for the markers.
fn check_authorize_fits(schema: &SchemaDef, table: &str, field: &str) -> Result<(), RtDbError> {
    let ctx = PrincipalCtx {
        user_id: Some("sample".into()),
        email: Some("sample@example.invalid".into()),
        ..PrincipalCtx::bypass()
    };
    let scan = Query {
        table: table.into(),
        ..Query::default()
    };
    if compile_query("sample", schema, &scan, &ctx, false).is_ok() {
        return Ok(());
    }
    Err(RtDbError::bad_request(format!(
        "cannot change the type of field '{table}.{field}': the authorize predicate would no \
         longer fit it (amend authorize first)"
    )))
}

/// The applier rebuilds every partial index whose predicate reads a retyped
/// field, so each predicate's literals must fit the new type.
fn check_predicates_fit(t: &TableDef, table: &str, field: &str) -> Result<(), RtDbError> {
    let unfit: Vec<&str> = indexes_reading(t, &[field])
        .into_iter()
        .filter(|ix| {
            ix.r#where
                .as_ref()
                .is_some_and(|pred| compile_filter_literal(pred, t).is_err())
        })
        .map(|ix| ix.name.as_str())
        .collect();
    if unfit.is_empty() {
        return Ok(());
    }
    Err(RtDbError::bad_request(format!(
        "drop index '{}' before changing the type of field '{table}.{field}'",
        unfit.join("', '")
    )))
}

fn plan_drop_field(schema: &mut SchemaDef, table: &str, field: &str) -> Result<(), RtDbError> {
    let t = table_mut(schema, table)?;
    // `authorize` is load-bearing for auth: silently clearing it (as
    // ownerField/collaboratorsField are below) would widen access. A field
    // the predicate still references must be untied explicitly — reject the
    // migration so the caller amends `authorize` first.
    if let Some(expr) = &t.authorize
        && filter_expr_references_field(expr, field)
    {
        return Err(RtDbError::bad_request(format!(
            "cannot drop field '{table}.{field}': still referenced by the authorize predicate (amend authorize first)"
        )));
    }
    if !t.fields.contains_key(field) {
        return Err(RtDbError::bad_request(format!(
            "dropped field '{table}.{field}' does not exist"
        )));
    }
    // ENH-028: a computed expression reading the dropped field would dangle —
    // every future write fails its stamp. Reject, naming the computed field,
    // so the caller amends the computed map first (a push removing the entry
    // leaves stored values in place).
    let mut computed_offender: Option<&String> = None;
    for (computed_field, expr) in &t.computed {
        let mut referenced = false;
        crate::value_expr::walk_value_expr_fields(expr, &mut |f| {
            if f == field {
                referenced = true;
            }
        });
        if referenced {
            computed_offender = Some(computed_field);
            break;
        }
    }
    if let Some(computed_field) = computed_offender {
        return Err(RtDbError::bad_request(format!(
            "cannot drop field '{table}.{field}': it is referenced by computed field '{table}.{computed_field}'; drop the computed field first"
        )));
    }
    // An index that names the field must be dropped first. The refusal is made
    // here because the committer validates the derived schema before the
    // applier runs, and validation would not name the drop as the cause.
    let blocking: Vec<&str> = t
        .indexes
        .iter()
        .filter(|ix| {
            ix.fields.iter().any(|f| f == field)
                || ix
                    .vector
                    .as_ref()
                    .is_some_and(|v| v.filter_fields.iter().any(|f| f == field))
                || ix
                    .r#where
                    .as_ref()
                    .is_some_and(|pred| filter_expr_references_field(pred, field))
        })
        .map(|ix| ix.name.as_str())
        .collect();
    if !blocking.is_empty() {
        return Err(RtDbError::bad_request(format!(
            "drop index '{}' before dropping field '{table}.{field}'",
            blocking.join("', '")
        )));
    }
    t.fields.remove(field);
    if t.owner_field.as_deref() == Some(field) {
        t.owner_field = None;
    }
    if t.collaborators_field.as_deref() == Some(field) {
        t.collaborators_field = None;
    }
    if t.auto_increment_field.as_deref() == Some(field) {
        t.auto_increment_field = None;
    }
    if t.updated_at_field.as_deref() == Some(field) {
        t.updated_at_field = None;
    }
    // Cleared the way `ownerField`/`collaboratorsField`/`autoIncrementField`
    // are above — the dropped field is gone, so the `ttl` declaration naming
    // it can no longer resolve.
    if t.ttl.as_ref().is_some_and(|ttl| ttl.field == field) {
        t.ttl = None;
    }
    // An entry KEYED on the dropped field goes with it (the `defaults`
    // discipline): the applier removes the stored key from every doc, so
    // leaving the entry would fail `validate_computed`'s declared-field rule
    // on the derived schema.
    t.computed.remove(field);
    t.defaults.remove(field);
    t.constraints.remove(field);
    t.field_descriptions.remove(field);
    Ok(())
}

fn plan_drop_table(schema: &mut SchemaDef, name: &str) -> Result<(), RtDbError> {
    if schema.tables.remove(name).is_none() {
        return Err(RtDbError::bad_request(format!(
            "dropped table '{name}' does not exist"
        )));
    }
    Ok(())
}

fn plan_drop_index(schema: &mut SchemaDef, table: &str, name: &str) -> Result<(), RtDbError> {
    let t = table_mut(schema, table)?;
    if !t.indexes.iter().any(|ix| ix.name == name) {
        return Err(RtDbError::bad_request(format!(
            "dropped index '{table}.{name}' does not exist"
        )));
    }
    t.indexes.retain(|ix| ix.name != name);
    Ok(())
}

fn plan_set_default(
    schema: &mut SchemaDef,
    table: &str,
    field: &str,
    value: &serde_json::Value,
) -> Result<(), RtDbError> {
    let t = table_mut(schema, table)?;
    let Some(ty) = t.fields.get(field) else {
        return Err(RtDbError::bad_request(format!(
            "setDefault target '{table}.{field}' does not exist"
        )));
    };
    // A computed field holds what its expression gives, never a supplied value.
    if t.computed.contains_key(field) {
        return Err(RtDbError::bad_request(format!(
            "setDefault target '{table}.{field}' is a computed field"
        )));
    }
    // RT-060: the backfilled value is written straight into `doc`, so it must
    // satisfy the same type and constraint rules a client write does — checked
    // here, before any row is touched.
    if !validate_value(ty, value) {
        return Err(RtDbError::schema(format!(
            "setDefault value for '{table}.{field}' does not match the field's declared type"
        )));
    }
    check_constraints_for_field(t, field, value)?;
    // data-only; schema unchanged
    Ok(())
}

fn plan_eval_expr(
    schema: &mut SchemaDef,
    table: &str,
    set: &str,
    expr: &ExprSource,
    where_clause: Option<&CondSource>,
) -> Result<(), RtDbError> {
    let t = table_mut(schema, table)?; // table must exist
    // RT-011: `set` must name a field DECLARED on the table (after any
    // preceding ops of this migrate have been applied to the plan schema — an
    // addField earlier in the directive list counts). The old allowance for
    // populating an undeclared key ("add it via a later additive push") let a
    // migrate write arbitrary undeclared keys into docs and bypassed the
    // type/constraint validation the declared-field write path enforces; a
    // populate flow must add the field (e.g. `optional<string>`) first. The
    // name is interpolated into the `jsonb_set` key literal, so the
    // identifier check stays.
    if !crate::schema::is_valid_identifier(set, crate::schema::MAX_FIELD_NAME_LEN) {
        return Err(RtDbError::bad_request(format!(
            "evalExpr 'set' must be a valid field name, got '{set}'"
        )));
    }
    if !t.fields.contains_key(set) {
        return Err(RtDbError::bad_request(format!(
            "evalExpr 'set' names undeclared field '{set}' on table '{table}' —              add the field (addFields) before migrating into it"
        )));
    }
    // ENH-020 / SEC-107: a typed `ValueExpr` payload is validated here — every
    // `Field` must name a declared field on this table, and the grammar is
    // closed (no subquery / function-call-by-name / raw-SQL node), so a typed
    // `expr` cannot carry an injection by construction. The typed `where` (a
    // `FilterExpr`) is likewise field-validated here via the same
    // `validate_filter_expr_fields` chokepoint the read path uses. The legacy
    // string `expr`/`where` forms remain raw SQL interpolated unbound, and the
    // planner does not inspect them. Their boundary is the admin gate
    // (`admin_migrate` admits a legacy `evalExpr` only to the root admin_key
    // holder) plus the apply-time database-role check, which refuses them
    // unless the role executing them is confined to the database (IMP-001: the
    // root key does not imply that). Retained for one deprecation cycle under
    // the dual-accept rollout.
    match expr {
        ExprSource::Typed(ve) => {
            validate_value_expr_fields(ve, t)?;
            check_arithmetic_operands(ve, t, table, set)?;
        }
        ExprSource::Legacy(_) => {}
    }
    if let Some(CondSource::Typed(f)) = where_clause {
        crate::schema::validate_filter_expr_fields(f, t, false, false)
            .map_err(|e| RtDbError::bad_request(e.message))?;
    }
    Ok(())
}

fn table_mut<'a>(schema: &'a mut SchemaDef, table: &str) -> Result<&'a mut TableDef, RtDbError> {
    schema
        .tables
        .get_mut(table)
        .ok_or_else(|| RtDbError::bad_request(format!("table '{table}' does not exist")))
}

/// Rewrite every `field` reference in `expr` that equals `from` to `to`, in
/// place. Used by `RenameField` to carry an `authorize` predicate across a
/// field rename (mirroring the ownerField/collaboratorsField rewrite).
/// `par_rt_db_core::engine::rename_filter_fields` (ARC-004) — shared with the
/// Rust client's in-memory engine.
fn rename_filter_fields(expr: &mut crate::query::FilterExpr, from: &str, to: &str) {
    par_rt_db_core::engine::rename_filter_fields(expr, from, to)
}

/// The `ValueExpr` half of the rename: rewrites every `Field` reference equal
/// to `from` to `to`, in place — the `&mut` mirror of
/// `value_expr::walk_value_expr_fields`. `Case.whens` predicates reuse
/// `rename_filter_fields` (the same rewrite `authorize` gets), so a rename
/// carries computed expressions across intact. `to` is fresh (the RenameField
/// arm rejects an existing target), so no reference set can collide.
/// `par_rt_db_core::engine::rename_value_expr_fields` (ARC-004) — shared with
/// the Rust client's in-memory engine.
fn rename_value_expr_fields(expr: &mut ValueExpr, from: &str, to: &str) {
    par_rt_db_core::engine::rename_value_expr_fields(expr, from, to)
}

/// True if any `field` reference in `expr` equals `field`. Used by `DropField`
/// to reject dropping a field the `authorize` predicate still depends on.
pub(super) fn filter_expr_references_field(expr: &crate::query::FilterExpr, field: &str) -> bool {
    use crate::query::FilterExpr;
    match expr {
        FilterExpr::Eq { field: f, .. }
        | FilterExpr::Neq { field: f, .. }
        | FilterExpr::Gt { field: f, .. }
        | FilterExpr::Gte { field: f, .. }
        | FilterExpr::Lt { field: f, .. }
        | FilterExpr::Lte { field: f, .. }
        | FilterExpr::In { field: f, .. }
        | FilterExpr::Contains { field: f, .. }
        | FilterExpr::Exists { field: f }
        | FilterExpr::OlderThan { field: f, .. } => f == field,
        FilterExpr::And { exprs } | FilterExpr::Or { exprs } => {
            exprs.iter().any(|e| filter_expr_references_field(e, field))
        }
        FilterExpr::Not { expr } => filter_expr_references_field(expr, field),
    }
}

pub(super) fn cast_name(cast: Cast) -> &'static str {
    match cast {
        Cast::ToString => "toString",
        Cast::ToNumber => "toNumber",
        Cast::ToInt64 => "toInt64",
        Cast::ToBoolean => "toBoolean",
    }
}

/// True if `cast` can coerce non-null values from `old`. Mirrors the matrix in the spec.
pub(super) fn cast_valid_for(cast: Cast, old: &FieldType) -> bool {
    use FieldType::*;
    matches!(
        (cast, crate::schema::strip_optional(old)),
        (Cast::ToString, String | Number | Boolean | Int64)
            | (Cast::ToNumber, String | Boolean | Int64)
            | (Cast::ToInt64, String | Number)
            | (Cast::ToBoolean, String | Number)
    )
}

// SEC-124 (recurring, prior SEC-008): the SQL-interpolation backstops here used
// to be `debug_assert!(is_valid_identifier(...))`, which the Dockerfile's
// `--release` build compiles away — so the stated control was absent from the
// deployed binary. These real checks return `BadRequest` instead, so a malformed
// identifier reaching the apply layer (a regression: upstream `SchemaDef::validate`
// and the existence checks in `validate_one` reject it first) is rejected loudly
// rather than emitted into SQL. Defense-in-depth — the bounds they enforce are
// also the bounds the interpolation depends on.
pub(super) fn require_field_ident(name: &str) -> Result<(), RtDbError> {
    if !is_valid_identifier(name, MAX_FIELD_NAME_LEN) {
        return Err(RtDbError::bad_request(format!(
            "invalid field identifier '{name}'"
        )));
    }
    Ok(())
}

pub(super) fn require_table_ident(name: &str) -> Result<(), RtDbError> {
    if !is_valid_identifier(name, MAX_TABLE_NAME_LEN) {
        return Err(RtDbError::bad_request(format!(
            "invalid table identifier '{name}'"
        )));
    }
    Ok(())
}

pub(super) fn require_index_ident(name: &str) -> Result<(), RtDbError> {
    if !is_valid_identifier(name, MAX_INDEX_NAME_LEN) {
        return Err(RtDbError::bad_request(format!(
            "invalid index identifier '{name}'"
        )));
    }
    Ok(())
}
/// What a typed `evalExpr` operand is statically known to be, for the
/// arithmetic nodes: `Numeric` and `Unknown` are admitted (an unknown operand
/// stays a runtime concern), `NonNumeric` is rejected at plan time.
enum OperandKind {
    Numeric,
    NonNumeric,
    Unknown,
}

fn field_operand_kind(ty: &FieldType) -> OperandKind {
    match ty {
        FieldType::Number | FieldType::Int64 => OperandKind::Numeric,
        FieldType::Optional { inner } => field_operand_kind(inner),
        FieldType::Literal { value } => literal_operand_kind(value),
        FieldType::Any | FieldType::Union { .. } => OperandKind::Unknown,
        _ => OperandKind::NonNumeric,
    }
}

fn literal_operand_kind(value: &serde_json::Value) -> OperandKind {
    match value {
        serde_json::Value::Number(_) => OperandKind::Numeric,
        serde_json::Value::Null => OperandKind::Unknown,
        serde_json::Value::String(text) => match text.trim().parse::<f64>() {
            Ok(n) if n.is_finite() => OperandKind::Numeric,
            _ => OperandKind::NonNumeric,
        },
        serde_json::Value::Bool(_) | serde_json::Value::Object(_) | serde_json::Value::Array(_) => {
            OperandKind::NonNumeric
        }
    }
}

fn operand_kind(ve: &ValueExpr, table: &TableDef) -> OperandKind {
    match ve {
        ValueExpr::Field { field } => table
            .fields
            .get(field)
            .map_or(OperandKind::Unknown, field_operand_kind),
        ValueExpr::Literal { value } => literal_operand_kind(value),
        ValueExpr::Now
        | ValueExpr::Add { .. }
        | ValueExpr::Sub { .. }
        | ValueExpr::Mul { .. }
        | ValueExpr::Div { .. }
        | ValueExpr::Cast {
            to: Cast::ToNumber | Cast::ToInt64,
            ..
        } => OperandKind::Numeric,
        ValueExpr::Cast {
            to: Cast::ToBoolean,
            ..
        } => OperandKind::NonNumeric,
        _ => OperandKind::Unknown,
    }
}

/// RT-064: rejects, before any row is touched, the arithmetic a typed
/// `evalExpr` can be proven to get wrong from its shape alone: an operand that
/// is definitely not a number (a boolean, object or array literal, a
/// non-numeric string, a field declared as a non-numeric type) and a literal
/// zero divisor. Errors name the directive. Whatever the shape cannot prove
/// (a divisor computed from a field, float overflow) is rejected at apply time
/// through `typed_expr_rejected`.
fn check_arithmetic_operands(
    ve: &ValueExpr,
    table: &TableDef,
    table_name: &str,
    set: &str,
) -> Result<(), RtDbError> {
    let reject =
        |what: &str| RtDbError::bad_request(format!("evalExpr on '{table_name}.{set}': {what}"));
    match ve {
        ValueExpr::Add { left, right }
        | ValueExpr::Sub { left, right }
        | ValueExpr::Mul { left, right }
        | ValueExpr::Div { left, right } => {
            for operand in [left, right] {
                if matches!(operand_kind(operand, table), OperandKind::NonNumeric) {
                    return Err(reject("arithmetic operand is not a number"));
                }
            }
            if let ValueExpr::Div { right, .. } = ve
                && let ValueExpr::Literal { value } = right.as_ref()
                && value.as_f64() == Some(0.0)
            {
                return Err(reject("division by zero"));
            }
            check_arithmetic_operands(left, table, table_name, set)?;
            check_arithmetic_operands(right, table, table_name, set)
        }
        ValueExpr::Concat { parts } | ValueExpr::Coalesce { parts } => {
            for p in parts {
                check_arithmetic_operands(p, table, table_name, set)?;
            }
            Ok(())
        }
        ValueExpr::Lower { value } | ValueExpr::Upper { value } | ValueExpr::Trim { value } => {
            check_arithmetic_operands(value, table, table_name, set)
        }
        ValueExpr::Cast { value, .. } => check_arithmetic_operands(value, table, table_name, set),
        ValueExpr::Case { whens, otherwise } => {
            for cw in whens {
                check_arithmetic_operands(&cw.then, table, table_name, set)?;
            }
            check_arithmetic_operands(otherwise, table, table_name, set)
        }
        ValueExpr::Field { .. } | ValueExpr::Literal { .. } | ValueExpr::Now => Ok(()),
    }
}

/// Walks a `ValueExpr` validating that every `Field` names a declared field on
/// `table` (the same chokepoint `FilterExpr` uses — `check_field_declared`).
/// Pure; called from `validate_one` so an unknown field fails the migration
/// plan before any DB work. `Case` branches recurse and their `when` predicates
/// go through the read path's `validate_filter_expr_fields`.
pub(crate) fn validate_value_expr_fields(
    ve: &ValueExpr,
    table: &TableDef,
) -> Result<(), RtDbError> {
    match ve {
        ValueExpr::Field { field } => {
            if !table.fields.contains_key(field) {
                return Err(RtDbError::bad_request(format!(
                    "evalExpr 'expr' references undeclared field '{field}'"
                )));
            }
        }
        ValueExpr::Literal { .. } | ValueExpr::Now => {}
        ValueExpr::Concat { parts } | ValueExpr::Coalesce { parts } => {
            for p in parts {
                validate_value_expr_fields(p, table)?;
            }
        }
        ValueExpr::Add { left, right }
        | ValueExpr::Sub { left, right }
        | ValueExpr::Mul { left, right }
        | ValueExpr::Div { left, right } => {
            validate_value_expr_fields(left, table)?;
            validate_value_expr_fields(right, table)?;
        }
        ValueExpr::Lower { value } | ValueExpr::Upper { value } | ValueExpr::Trim { value } => {
            validate_value_expr_fields(value, table)?
        }
        ValueExpr::Cast { value, .. } => validate_value_expr_fields(value, table)?,
        ValueExpr::Case { whens, otherwise } => {
            for cw in whens {
                crate::schema::validate_filter_expr_fields(&cw.when, table, false, false)
                    .map_err(|e| RtDbError::bad_request(e.message))?;
                validate_value_expr_fields(&cw.then, table)?;
            }
            validate_value_expr_fields(otherwise, table)?;
        }
    }
    Ok(())
}
