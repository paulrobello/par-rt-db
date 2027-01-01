//! Schema-migration directive application (`apply_migration_directive`) and the
//! destructive-change detector.
//!
//! Extracted from `in_memory.rs` (QA-108). Pure file movement. The directive
//! applier widens from private to `pub(super)` so `migrate_schema` (in `mod.rs`)
//! can call it; `detect_destructive_changes` likewise widens to `pub(super)` so
//! `push_schema` can call it. The `admin` feature gating is unchanged.

use super::*;

#[cfg(feature = "admin")]
impl InMemoryRtDbClient {
    pub(super) fn apply_migration_directive(
        &mut self,
        planned: &mut SchemaDef,
        d: &crate::wire::admin::Directive,
    ) -> Result<(crate::wire::admin::DirectiveReport, Option<String>), RtDbError> {
        use crate::wire::admin::Directive;
        match d {
            Directive::RenameField { table, from, to } => {
                self.apply_rename_field_directive(planned, table, from, to)
            }
            Directive::RenameTable { from, to } => {
                self.apply_rename_table_directive(planned, from, to)
            }
            Directive::ChangeType {
                table,
                field,
                to,
                cast,
                default,
            } => {
                self.apply_change_type_directive(planned, table, field, to, cast, default.as_ref())
            }
            Directive::DropField { table, field } => {
                self.apply_drop_field_directive(planned, table, field)
            }
            Directive::DropTable { name } => self.apply_drop_table_directive(planned, name),
            Directive::DropIndex { table, name } => {
                self.apply_drop_index_directive(planned, table, name)
            }
            Directive::SetDefault {
                table,
                field,
                value,
            } => self.apply_set_default_directive(planned, table, field, value),
            Directive::EvalExpr { table, .. } => self.apply_eval_expr_directive(table),
        }
    }

    /// `renameField` directive — one function per directive kind, dispatched
    /// by [`Self::apply_migration_directive`]. Mirrors the ts/python engines'
    /// `applyRenameFieldDirective` / `_apply_rename_field_directive`.
    fn apply_rename_field_directive(
        &mut self,
        planned: &mut SchemaDef,
        table: &str,
        from: &str,
        to: &str,
    ) -> Result<(crate::wire::admin::DirectiveReport, Option<String>), RtDbError> {
        use crate::wire::admin::DirectiveReport;
        let t = migrate_table_mut(planned, table)?;
        // Server physical names are lowercased, so a case-only twin collides.
        if t.fields.contains_key(to)
            || t.fields
                .keys()
                .any(|f| f != from && f.eq_ignore_ascii_case(to))
        {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!("rename target '{table}.{to}' already exists"),
            ));
        }
        let ft = t.fields.remove(from).ok_or_else(|| {
            RtDbError::new(
                ErrorCode::BadRequest,
                format!("renamed field '{table}.{from}' does not exist"),
            )
        })?;
        t.fields.insert(to.to_string(), ft);
        for ix in t.indexes.iter_mut() {
            let filters = ix
                .vector
                .iter_mut()
                .flat_map(|v| v.filter_fields.iter_mut());
            for f in ix.fields.iter_mut().chain(filters) {
                if f == from {
                    *f = to.to_string();
                }
            }
            if let Some(pred) = ix.r#where.as_mut() {
                rename_filter_fields(pred, from, to);
            }
        }
        if t.owner_field.as_deref() == Some(from) {
            t.owner_field = Some(to.to_string());
        }
        if t.collaborators_field.as_deref() == Some(from) {
            t.collaborators_field = Some(to.to_string());
        }
        // QA-002: `autoIncrementField`, `updatedAtField`, and `ttl.field` are
        // name-bearing surfaces the same way `ownerField`/`collaboratorsField`
        // are — missed here previously. Mirrors server `migrate::rename_field_refs`.
        if t.auto_increment_field.as_deref() == Some(from) {
            t.auto_increment_field = Some(to.to_string());
        }
        if t.updated_at_field.as_deref() == Some(from) {
            t.updated_at_field = Some(to.to_string());
        }
        if let Some(ttl) = t.ttl.as_mut()
            && ttl.field == from
        {
            ttl.field = to.to_string();
        }
        // QA-002: the `authorize` predicate follows the rename the way
        // `computed` expressions do — missed here previously. Mirrors server
        // `migrate::rename_field_refs`.
        if let Some(expr) = t.authorize.as_mut() {
            rename_filter_fields(expr, from, to);
        }
        // ENH-028: the computed map follows the rename the way the field,
        // indexes, and owner/collaborator hints do — an entry KEYED on the
        // renamed field moves to the new name (its declared field moved;
        // leaving it keyed on `from` would fail `validate_computed`'s
        // declared-field rule on the derived schema), and every expression's
        // `Field` references (including `Case.whens` predicates) are
        // rewritten to read the renamed doc key. Input values are unchanged
        // by the rename, so stored computed values stay correct; the next
        // write re-stamps. Mirrors server `migrate::validate_one`'s RenameField
        // arm.
        if let Some(expr) = t.computed.remove(from) {
            t.computed.insert(to.to_string(), expr);
        }
        if let Some(text) = t.field_descriptions.remove(from) {
            t.field_descriptions.insert(to.to_string(), text);
        }
        for expr in t.computed.values_mut() {
            rename_value_expr_fields(expr, from, to);
        }
        // QA-002: `defaults` is keyed by field name the same way `computed`
        // is — the entry moves to the new key. Missed here previously.
        if let Some(value) = t.defaults.remove(from) {
            t.defaults.insert(to.to_string(), value);
        }
        let mut affected = 0i64;
        for ((tname, _), row) in self.docs.iter_mut() {
            if tname != table {
                continue;
            }
            if let Some(obj) = row.doc.as_object_mut()
                && let Some(v) = obj.remove(from)
            {
                obj.insert(to.to_string(), v);
                affected += 1;
            }
        }
        Ok((
            DirectiveReport {
                op: "renameField".into(),
                affected_rows: affected,
                ..Default::default()
            },
            Some(table.to_string()),
        ))
    }

    /// `renameTable` directive — one function per directive kind, dispatched
    /// by [`Self::apply_migration_directive`]. Mirrors the ts/python engines'
    /// `applyRenameTableDirective` / `_apply_rename_table_directive`.
    fn apply_rename_table_directive(
        &mut self,
        planned: &mut SchemaDef,
        from: &str,
        to: &str,
    ) -> Result<(crate::wire::admin::DirectiveReport, Option<String>), RtDbError> {
        use crate::wire::admin::DirectiveReport;
        if planned.tables.contains_key(to)
            || planned
                .tables
                .keys()
                .any(|t| t != from && t.eq_ignore_ascii_case(to))
        {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!("rename target table '{to}' already exists"),
            ));
        }
        let mut def = planned.tables.remove(from).ok_or_else(|| {
            RtDbError::new(
                ErrorCode::BadRequest,
                format!("renamed table '{from}' does not exist"),
            )
        })?;
        // Id references to `from` follow the rename, the renamed table's own
        // included.
        for ft in planned
            .tables
            .values_mut()
            .chain(std::iter::once(&mut def))
            .flat_map(|t| t.fields.values_mut())
        {
            rename_id_refs(ft, from, to);
        }
        planned.tables.insert(to.to_string(), def);
        // Rename the live doc keys `(from, id)` → `(to, id)`.
        let ids: Vec<String> = self
            .docs
            .keys()
            .filter_map(|(t, id)| if t == from { Some(id.clone()) } else { None })
            .collect();
        for id in ids {
            if let Some(row) = self.docs.remove(&(from.to_string(), id.clone())) {
                self.docs.insert((to.to_string(), id), row);
            }
        }
        Ok((
            DirectiveReport {
                op: "renameTable".into(),
                affected_rows: 0,
                ..Default::default()
            },
            Some(to.to_string()),
        ))
    }

    /// `changeType` directive — one function per directive kind, dispatched
    /// by [`Self::apply_migration_directive`]. Mirrors the ts/python engines'
    /// `applyChangeTypeDirective` / `_apply_change_type_directive`.
    fn apply_change_type_directive(
        &mut self,
        planned: &mut SchemaDef,
        table: &str,
        field: &str,
        to: &FieldType,
        cast: &crate::wire::admin::Cast,
        default: Option<&Value>,
    ) -> Result<(crate::wire::admin::DirectiveReport, Option<String>), RtDbError> {
        use crate::wire::admin::DirectiveReport;
        let t = migrate_table_mut(planned, table)?;
        let old_ty = t.fields.get(field).ok_or_else(|| {
            RtDbError::new(
                ErrorCode::BadRequest,
                format!("changed field '{table}.{field}' does not exist"),
            )
        })?;
        if matches!(old_ty, FieldType::Optional { .. }) && !matches!(to, FieldType::Optional { .. })
        {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!(
                    "changeType for {table}.{field} requires an optional target for an optional source"
                ),
            ));
        }
        if !cast_valid_for(*cast, super::validate::strip_optional(old_ty)) {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!("cast {cast:?} is not valid for {table}.{field}"),
            ));
        }
        // A computed field holds what its expression gives, never a supplied value.
        let computed = t.computed.contains_key(field);
        if computed && default.is_some_and(|d| !d.is_null()) {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!("changeType default target '{table}.{field}' is a computed field"),
            ));
        }
        let fallback = match default.filter(|d| !d.is_null()) {
            None => None,
            Some(d) => match coerce_value(*cast, d).filter(|v| validate_value(to, v)) {
                Some(v) => Some(v),
                None => {
                    return Err(RtDbError::new(
                        ErrorCode::BadRequest,
                        format!(
                            "changeType default for {table}.{field} is not representable under cast {cast:?}"
                        ),
                    ));
                }
            },
        };
        // The new type goes in first so the constraint check below reads it; a
        // failed directive discards `planned`.
        t.fields.insert(field.to_string(), to.clone());
        check_predicates_fit(t, table, field)?;
        check_authorize_fits(t, table, field)?;
        let field_owned = field.to_string();
        let mut affected = 0i64;
        let now = (self.now)();
        let restamp = computed.then(|| {
            let mut only = t.clone();
            only.computed.retain(|name, _| name == field);
            only
        });
        for ((tname, _), row) in self.docs.iter_mut() {
            if tname != table {
                continue;
            }
            let Some(obj) = row.doc.as_object_mut() else {
                continue;
            };
            let Some(val) = obj.get(&field_owned).filter(|v| !v.is_null()).cloned() else {
                continue;
            };
            affected += 1;
            let coerced = coerce_value(*cast, &val).filter(|v| validate_value(to, v));
            let Some(new_val) = coerced.or_else(|| fallback.clone()) else {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    format!(
                        "changeType cannot coerce value in {table}.{} ({val}) and no default given",
                        row.id
                    ),
                ));
            };
            super::validate::check_constraints_for_field(t, field, &new_val)?;
            obj.insert(field_owned.clone(), new_val);
            if let Some(only) = &restamp {
                *obj = stamp_computed(only, std::mem::take(obj), now)?;
                let fits = match obj.get(&field_owned) {
                    Some(v) => validate_value(to, v),
                    None => matches!(to, FieldType::Optional { .. }),
                };
                if !fits {
                    return Err(RtDbError::new(
                        ErrorCode::BadRequest,
                        format!(
                            "changeType of computed field '{table}.{field}': its expression does not give the new type (doc {})",
                            row.id
                        ),
                    ));
                }
            }
        }
        Ok((
            DirectiveReport {
                op: "changeType".into(),
                affected_rows: affected,
                ..Default::default()
            },
            Some(table.to_string()),
        ))
    }

    /// `dropField` directive — one function per directive kind, dispatched
    /// by [`Self::apply_migration_directive`]. Mirrors the ts/python engines'
    /// `applyDropFieldDirective` / `_apply_drop_field_directive`.
    fn apply_drop_field_directive(
        &mut self,
        planned: &mut SchemaDef,
        table: &str,
        field: &str,
    ) -> Result<(crate::wire::admin::DirectiveReport, Option<String>), RtDbError> {
        use crate::wire::admin::DirectiveReport;
        let t = migrate_table_mut(planned, table)?;
        if !t.fields.contains_key(field) {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!("dropped field '{table}.{field}' does not exist"),
            ));
        }
        // ENH-028: a computed expression reading the dropped field would
        // dangle — every future write fails its stamp. Reject, naming the
        // computed field, so the caller amends the computed map first (a
        // push removing the entry leaves stored values in place). Mirrors
        // server `migrate::validate_one`'s DropField arm.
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
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!(
                    "cannot drop field '{table}.{field}': it is referenced by computed field '{table}.{computed_field}'; drop the computed field first"
                ),
            ));
        }
        // Server `migrate::apply_drop_field`: an index that names the field
        // must be dropped first.
        let blocking: Vec<&str> = t
            .indexes
            .iter()
            .filter(|ix| {
                ix.fields.iter().any(|f| f == field)
                    || ix
                        .vector
                        .as_ref()
                        .is_some_and(|v| v.filter_fields.iter().any(|f| f == field))
                    || ix.r#where.as_ref().is_some_and(|pred| {
                        let mut reads = false;
                        crate::value_expr::walk_filter_expr_fields(pred, &mut |f| {
                            reads |= f == field;
                        });
                        reads
                    })
            })
            .map(|ix| ix.name.as_str())
            .collect();
        if !blocking.is_empty() {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!(
                    "drop index '{}' before dropping field '{table}.{field}'",
                    blocking.join("', '")
                ),
            ));
        }
        t.fields.remove(field);
        if t.owner_field.as_deref() == Some(field) {
            t.owner_field = None;
        }
        if t.collaborators_field.as_deref() == Some(field) {
            t.collaborators_field = None;
        }
        // An entry KEYED on the dropped field goes with it: the applier
        // removes the stored key from every doc, so leaving the entry would
        // fail `validate_computed`'s declared-field rule on the derived
        // schema.
        t.computed.remove(field);
        t.field_descriptions.remove(field);
        // `affected_rows` counts only rows whose `doc` actually changes
        // (rows carrying the field) — server parity. `obj.remove` returns
        // the removed value, so count the row iff the key was present.
        let mut affected = 0i64;
        for ((tname, _), row) in self.docs.iter_mut() {
            if tname != table {
                continue;
            }
            if let Some(obj) = row.doc.as_object_mut()
                && obj.remove(field).is_some()
            {
                affected += 1;
            }
        }
        Ok((
            DirectiveReport {
                op: "dropField".into(),
                affected_rows: affected,
                ..Default::default()
            },
            Some(table.to_string()),
        ))
    }

    /// `dropTable` directive — one function per directive kind, dispatched
    /// by [`Self::apply_migration_directive`]. Mirrors the ts/python engines'
    /// `applyDropTableDirective` / `_apply_drop_table_directive`.
    fn apply_drop_table_directive(
        &mut self,
        planned: &mut SchemaDef,
        name: &str,
    ) -> Result<(crate::wire::admin::DirectiveReport, Option<String>), RtDbError> {
        use crate::wire::admin::DirectiveReport;
        if planned.tables.remove(name).is_none() {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!("dropped table '{name}' does not exist"),
            ));
        }
        let to_remove: Vec<String> = self
            .docs
            .keys()
            .filter_map(|(t, id)| if t == name { Some(id.clone()) } else { None })
            .collect();
        let affected = to_remove.len() as i64;
        for id in to_remove {
            self.docs.remove(&(name.to_string(), id));
        }
        Ok((
            DirectiveReport {
                op: "dropTable".into(),
                affected_rows: affected,
                ..Default::default()
            },
            Some(name.to_string()),
        ))
    }

    /// `dropIndex` directive — one function per directive kind, dispatched
    /// by [`Self::apply_migration_directive`]. Mirrors the ts/python engines'
    /// `applyDropIndexDirective` / `_apply_drop_index_directive`.
    fn apply_drop_index_directive(
        &mut self,
        planned: &mut SchemaDef,
        table: &str,
        name: &str,
    ) -> Result<(crate::wire::admin::DirectiveReport, Option<String>), RtDbError> {
        use crate::wire::admin::DirectiveReport;
        let t = migrate_table_mut(planned, table)?;
        if !t.indexes.iter().any(|ix| ix.name == name) {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!("dropped index '{table}.{name}' does not exist"),
            ));
        }
        t.indexes.retain(|ix| ix.name != name);
        Ok((
            DirectiveReport {
                op: "dropIndex".into(),
                affected_rows: 0,
                ..Default::default()
            },
            Some(table.to_string()),
        ))
    }

    /// `setDefault` directive — one function per directive kind, dispatched
    /// by [`Self::apply_migration_directive`]. Mirrors the ts/python engines'
    /// `applySetDefaultDirective` / `_apply_set_default_directive`.
    fn apply_set_default_directive(
        &mut self,
        planned: &mut SchemaDef,
        table: &str,
        field: &str,
        value: &Value,
    ) -> Result<(crate::wire::admin::DirectiveReport, Option<String>), RtDbError> {
        use crate::wire::admin::DirectiveReport;
        let t = migrate_table_mut(planned, table)?;
        let Some(ty) = t.fields.get(field) else {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!("setDefault target '{table}.{field}' does not exist"),
            ));
        };
        // A computed field holds what its expression gives, never a supplied value.
        if t.computed.contains_key(field) {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!("setDefault target '{table}.{field}' is a computed field"),
            ));
        }
        if !validate_value(ty, value) {
            return Err(RtDbError::new(
                ErrorCode::SchemaViolation,
                format!(
                    "setDefault value for '{table}.{field}' does not match the field's declared type"
                ),
            ));
        }
        super::validate::check_constraints_for_field(t, field, value)?;
        let mut affected = 0i64;
        for ((tname, _), row) in self.docs.iter_mut() {
            if tname != table {
                continue;
            }
            if let Some(obj) = row.doc.as_object_mut()
                && !obj.contains_key(field)
            {
                obj.insert(field.to_string(), value.clone());
                affected += 1;
            }
        }
        if t.auto_increment_field.as_deref() == Some(field)
            && self.highest_stored(table, field) == i64::MAX
        {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!(
                    "setDefault on '{table}.{field}' leaves a value the autoIncrementField cannot count past"
                ),
            ));
        }
        Ok((
            DirectiveReport {
                op: "setDefault".into(),
                affected_rows: affected,
                ..Default::default()
            },
            Some(table.to_string()),
        ))
    }

    /// The largest int64 the table's rows hold in `field`, or 0.
    fn highest_stored(&self, table: &str, field: &str) -> i64 {
        self.docs
            .iter()
            .filter(|(key, _)| key.0 == table)
            .filter_map(|(_, row)| row.doc.get(field)?.as_str()?.parse::<i64>().ok())
            .max()
            .unwrap_or(0)
    }

    /// Moves every counter past the stored values after a committed
    /// `setDefault`, so later inserts do not repeat them. It reads the final
    /// schema, not the directive's names: a later rename changes those.
    pub(super) fn advance_migrated_counters(
        &mut self,
        directives: &[crate::wire::admin::Directive],
    ) {
        use crate::wire::admin::Directive;
        if !directives
            .iter()
            .any(|d| matches!(d, Directive::SetDefault { .. }))
        {
            return;
        }
        let highest: Vec<(String, i64)> = self
            .tables
            .iter()
            .filter_map(|(name, def)| {
                let field = def.auto_increment_field.as_deref()?;
                Some((name.clone(), self.highest_stored(name, field)))
            })
            .collect();
        for (name, value) in highest {
            let counter = self.auto_increment_counters.entry(name).or_insert(0);
            *counter = (*counter).max(value);
        }
    }

    /// `evalExpr` directive — no in-memory SQL engine exists, so both the
    /// ENH-020 typed `ValueExpr` path and the legacy raw-SQL path raise
    /// `BadRequest`. Mirrors the ts/python engines' `applyEvalExprDirective` /
    /// `_apply_eval_expr_directive`.
    fn apply_eval_expr_directive(
        &mut self,
        table: &str,
    ) -> Result<(crate::wire::admin::DirectiveReport, Option<String>), RtDbError> {
        Err(RtDbError::new(
            ErrorCode::BadRequest,
            format!("evalExpr unsupported in-memory (table '{table}')"),
        ))
    }
}

/// Rewrite `Id.table` from `from` to `to` at any depth, keeping `on_delete`.
#[cfg(feature = "admin")]
fn rename_id_refs(ty: &mut FieldType, from: &str, to: &str) {
    match ty {
        FieldType::Id { table, .. } if table == from => *table = to.to_string(),
        FieldType::Optional { inner } => rename_id_refs(inner, from, to),
        FieldType::Array { element } => rename_id_refs(element, from, to),
        FieldType::Record { value } => rename_id_refs(value, from, to),
        FieldType::Union { variants } => {
            variants
                .iter_mut()
                .for_each(|v| rename_id_refs(v, from, to));
        }
        FieldType::Object { fields } => {
            fields
                .values_mut()
                .for_each(|f| rename_id_refs(f, from, to));
        }
        _ => {}
    }
}

/// Resolves a mutable table definition from a working schema, returning the
/// server-shaped `BAD_REQUEST` when the table is absent. Ports
/// `migrateTable` (`ts-client/src/in_memory.ts:965-971`) and mirrors server
/// `migrate::table_mut`.
#[cfg(feature = "admin")]
fn migrate_table_mut<'a>(
    schema: &'a mut SchemaDef,
    table: &str,
) -> Result<&'a mut TableDef, RtDbError> {
    schema.tables.get_mut(table).ok_or_else(|| {
        RtDbError::new(
            ErrorCode::BadRequest,
            format!("table '{table}' does not exist"),
        )
    })
}

/// Rewrite every `field` reference in `expr` that equals `from` to `to`, in
/// place. Used by `RenameField` to carry `Case.whens` predicates (and any
/// other `FilterExpr` the schema carries) across a field rename.
/// `par_rt_db_core::engine::rename_filter_fields` (ARC-004) — shared with the
/// server.
#[cfg(feature = "admin")]
fn rename_filter_fields(expr: &mut FilterExpr, from: &str, to: &str) {
    par_rt_db_core::engine::rename_filter_fields(expr, from, to)
}

/// The `ValueExpr` half of the rename: rewrites every `Field` reference equal
/// to `from` to `to`, in place — the `&mut` mirror of
/// `value_expr::walk_value_expr_fields`. `Case.whens` predicates reuse
/// [`rename_filter_fields`], so a rename carries computed expressions across
/// intact. `to` is fresh (the RenameField arm rejects an existing target), so
/// no reference set can collide. `par_rt_db_core::engine::rename_value_expr_fields`
/// (ARC-004) — shared with the server.
#[cfg(feature = "admin")]
fn rename_value_expr_fields(expr: &mut crate::value_expr::ValueExpr, from: &str, to: &str) {
    par_rt_db_core::engine::rename_value_expr_fields(expr, from, to)
}

/// True iff `cast` can coerce from `old` — a port of server
/// `migrate::cast_valid_for` and ts-client `castValidFor`. Locks the same
/// coercion matrix as the server (the closed set of sound source types per
/// cast).
#[cfg(feature = "admin")]
fn cast_valid_for(cast: crate::wire::admin::Cast, old: &FieldType) -> bool {
    use crate::wire::admin::Cast;
    use FieldType::*;
    matches!(
        (cast, old),
        (Cast::ToString, String | Number | Boolean | Int64)
            | (Cast::ToNumber, String | Boolean | Int64)
            | (Cast::ToInt64, String | Number)
            | (Cast::ToBoolean, String | Number)
    )
}

/// The int64 a whole float names, or `None` for a fraction or a value outside
/// `[-2^63, 2^63)`.
#[cfg(feature = "admin")]
fn whole_f64_to_i64(f: f64) -> Option<i64> {
    const LIMIT: f64 = 9_223_372_036_854_775_808.0;
    (f.fract() == 0.0 && (-LIMIT..LIMIT).contains(&f)).then_some(f as i64)
}

/// Pure Rust coercion mirroring server `migrate::coerce_value` and ts-client
/// `coerceValue`. Returns `None` if the value cannot be coerced under this cast;
/// the caller then substitutes `default` if supplied or raises a row-named
/// `BadRequest`. `ToInt64` emits a decimal-string JSON value (int64 travels as
/// a canonical decimal string on this wire — see `FEATURE_MATRIX.md` #13);
/// `ToNumber` emits a JSON number. The other casts produce the natural JSON
/// representation.
#[cfg(feature = "admin")]
fn coerce_value(cast: crate::wire::admin::Cast, v: &Value) -> Option<Value> {
    use crate::wire::admin::Cast;
    use serde_json::json;
    match (cast, v) {
        (Cast::ToString, Value::String(_)) => Some(v.clone()),
        (Cast::ToString, Value::Number(n)) => Some(Value::String(n.to_string())),
        (Cast::ToString, Value::Bool(b)) => Some(Value::String(b.to_string())),
        (Cast::ToString, _) => None,
        (Cast::ToNumber, Value::String(s)) => match s.parse::<f64>() {
            Ok(n) if n.is_finite() => Some(json!(n)),
            _ => None,
        },
        (Cast::ToNumber, Value::Number(_)) => Some(v.clone()),
        (Cast::ToNumber, Value::Bool(b)) => Some(json!(if *b { 1.0 } else { 0.0 })),
        (Cast::ToNumber, _) => None,
        (Cast::ToInt64, Value::String(s)) => parse_canonical_i64(s).map(|i| json!(i.to_string())),
        (Cast::ToInt64, Value::Number(n)) => n
            .as_i64()
            .or_else(|| n.as_f64().and_then(whole_f64_to_i64))
            .map(|i| json!(i.to_string())),
        (Cast::ToInt64, _) => None,
        (Cast::ToBoolean, Value::String(s)) => match s.as_str() {
            "true" | "1" => Some(Value::Bool(true)),
            "false" | "0" => Some(Value::Bool(false)),
            _ => None,
        },
        (Cast::ToBoolean, Value::Number(n)) => {
            Some(Value::Bool(n.as_f64().map(|f| f != 0.0).unwrap_or(true)))
        }
        (Cast::ToBoolean, _) => None,
    }
}

/// Mirrors `server/src/ddl.rs::detect_destructive_changes`: walks `old` and
/// rejects any removed table, removed field, changed field type (except a safe
/// widening — literal-union growth or additive-optional nested object fields,
/// both additive and allowed — see `schema::is_widening_of`), or removed/changed
/// index with
/// [`ErrorCode::BadRequest`]. Additive changes (new tables, new fields, new
/// indexes, widening `Optional`/`Union`/`Any` inner types via a fresh push) pass
/// through — `push_schema` then folds the new schema into `self.tables` without
/// touching stored docs.
///
/// The comparison itself is `par_rt_db_core::engine::detect_destructive_changes`
/// (ARC-004) — shared with the server; this wrapper only translates the core's
/// plain `String` message into this crate's `RtDbError` envelope.
pub(super) fn detect_destructive_changes(
    old: &SchemaDef,
    new: &SchemaDef,
) -> Result<(), RtDbError> {
    par_rt_db_core::engine::detect_destructive_changes(old, new)
        .map_err(|msg| RtDbError::new(ErrorCode::BadRequest, msg))
}

/// Computed-field push validation (ENH-028) — a port of server
/// `schema::TableDef::validate_computed`, the six rules in the same order:
/// 1. every `computed` key names a declared field;
/// 2. the key is not one of the server-stamped declaration fields
///    (`ownerField`/`collaboratorsField`/`autoIncrementField`) — those carry
///    their own stamping authority and a computed entry would fight it on
///    every write;
/// 3. every field the expression references (including `Case.when` filter
///    fields) is declared and not itself computed (no chained or cyclic
///    evaluation);
/// 4. `Case.when` filters reject principal markers — computed exprs run on
///    every write with no interactive principal, so a `$user`/`$email` marker
///    has no value to resolve;
/// 5. when the expression's result kind is statically known, the field's type
///    must accept a value of that kind;
/// 6. the table's `authorize` predicate references no computed field.
///
/// Unlike the other rules in [`SchemaDef::validate`] (which mirror the
/// server's `SCHEMA_VIOLATION`s), these reject with `BAD_REQUEST` — the same
/// code the server's `validate_computed` raises, which the semantics-corpus
/// `pushError` cases pin.
fn validate_computed(table_name: &str, table: &TableDef) -> Result<(), RtDbError> {
    use crate::value_expr::walk_filter_expr_fields;
    use crate::value_expr::walk_value_expr_fields;

    for (field, expr) in &table.computed {
        if !table.fields.contains_key(field) {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!("computed field '{table_name}.{field}' is not a declared field"),
            ));
        }
        if table.owner_field.as_deref() == Some(field.as_str()) {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!("computed field '{table_name}.{field}' must not be the table's ownerField"),
            ));
        }
        if table.collaborators_field.as_deref() == Some(field.as_str()) {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!(
                    "computed field '{table_name}.{field}' must not be the table's collaboratorsField"
                ),
            ));
        }
        if table.auto_increment_field.as_deref() == Some(field.as_str()) {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!(
                    "computed field '{table_name}.{field}' must not be the table's autoIncrementField"
                ),
            ));
        }
        // First offense wins; the walk covers `Field` nodes and every
        // `Case.when` filter field.
        let mut offender: Option<String> = None;
        walk_value_expr_fields(expr, &mut |referenced| {
            if offender.is_some() {
                return;
            }
            if !table.fields.contains_key(referenced) {
                offender = Some(format!(
                    "computed field '{table_name}.{field}' references undeclared field '{referenced}'"
                ));
            } else if table.computed.contains_key(referenced) {
                offender = Some(format!(
                    "computed field '{table_name}.{field}' references computed field '{referenced}' (computed fields may not reference each other)"
                ));
            }
        });
        if let Some(message) = offender {
            return Err(RtDbError::new(ErrorCode::BadRequest, message));
        }
        validate_computed_case_whens(expr)?;
        if let Some(kind) = infer_static_kind(expr) {
            let sample = match kind {
                StaticKind::String => Value::String("s".into()),
                StaticKind::Number => Value::from(1),
                // Int64's wire form is a decimal STRING (the RT-052
                // canonical spelling), so the sample is "1", not 1.
                StaticKind::Int64 => Value::String("1".into()),
                StaticKind::Boolean => Value::Bool(true),
            };
            // `validate_value` is the wire contract, but int64's wire form is
            // a decimal STRING: a Number-kind result can never validate
            // (arithmetic yields JSON numbers), while a String-kind one can
            // ("42") — decimal-ness stays a runtime `validate_doc` check.
            // Optional unwrapping admits the nullable spelling.
            let mut inner = &table.fields[field];
            while let FieldType::Optional { inner: deeper } = inner {
                inner = deeper;
            }
            let accepts = validate_value(&table.fields[field], &sample)
                || (matches!(inner, FieldType::Int64) && matches!(kind, StaticKind::String));
            if !accepts {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    format!(
                        "computed field '{table_name}.{field}' produces {}, which the field type does not accept",
                        kind.as_str()
                    ),
                ));
            }
        }
    }
    // Rule 6: authorize runs pre-stamp on the insert paths, so a predicate
    // over a computed field would read client input.
    if let Some(authorize) = &table.authorize {
        let mut offender: Option<String> = None;
        walk_filter_expr_fields(authorize, &mut |referenced| {
            if offender.is_none() && table.computed.contains_key(referenced) {
                offender = Some(referenced.to_string());
            }
        });
        if let Some(field) = offender {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!(
                    "computed field '{table_name}.{field}' must not be referenced by the table's authorize predicate (authorize predicates may not reference computed fields)"
                ),
            ));
        }
    }
    Ok(())
}

/// Walks a computed expression's `Case` nodes rejecting principal markers in
/// each `when` filter — the engine-side half of server
/// `schema::validate_computed_case_whens` (the server reuses the query
/// boundary's marker-rejecting filter validation; the engine's filter
/// validation has no marker mode, so this is the marker rule alone — the
/// field-declared rule is already covered by rule 3's walk). `then`/
/// `otherwise` recurse so a `Case` nested inside a branch is covered.
fn validate_computed_case_whens(ve: &crate::value_expr::ValueExpr) -> Result<(), RtDbError> {
    use crate::value_expr::ValueExpr;
    match ve {
        ValueExpr::Case { whens, otherwise } => {
            for cw in whens {
                if let Some(field) = filter_expr_marker_field(&cw.when) {
                    return Err(RtDbError::new(
                        ErrorCode::BadRequest,
                        format!(
                            "principal markers ({{\"$user\":true}}/{{\"$email\":true}}) are not allowed in computed expressions (field '{field}')"
                        ),
                    ));
                }
                // `olderThan` is by-query-only: a computed `case` when runs on
                // every write, and an execution-time-relative cutoff has no
                // meaning there (the server rejects it via the same
                // `validate_filter_expr_fields(_, _, false, false)` call,
                // mapped to BAD_REQUEST like every computed rule).
                if filter_expr_has_older_than(&cw.when) {
                    return Err(RtDbError::new(
                        ErrorCode::BadRequest,
                        "olderThan filter is only allowed in patchByQuery/deleteByQuery filters",
                    ));
                }
                validate_computed_case_whens(&cw.then)?;
            }
            validate_computed_case_whens(otherwise)
        }
        ValueExpr::Concat { parts } | ValueExpr::Coalesce { parts } => {
            for p in parts {
                validate_computed_case_whens(p)?;
            }
            Ok(())
        }
        ValueExpr::Add { left, right }
        | ValueExpr::Sub { left, right }
        | ValueExpr::Mul { left, right }
        | ValueExpr::Div { left, right } => {
            validate_computed_case_whens(left)?;
            validate_computed_case_whens(right)
        }
        ValueExpr::Lower { value }
        | ValueExpr::Upper { value }
        | ValueExpr::Trim { value }
        | ValueExpr::Cast { value, .. } => validate_computed_case_whens(value),
        ValueExpr::Field { .. } | ValueExpr::Literal { .. } | ValueExpr::Now => Ok(()),
    }
}

/// The first leaf field whose value (or `in` value list) carries a principal
/// marker, if any — the marker-rejecting walk the server folds into
/// `validate_filter_expr_fields(_, _, false)`.
fn filter_expr_marker_field(expr: &FilterExpr) -> Option<String> {
    match expr {
        FilterExpr::Eq { field, value }
        | FilterExpr::Neq { field, value }
        | FilterExpr::Gt { field, value }
        | FilterExpr::Gte { field, value }
        | FilterExpr::Lt { field, value }
        | FilterExpr::Lte { field, value }
        | FilterExpr::Contains { field, value } => {
            is_principal_marker(value).then(|| field.clone())
        }
        FilterExpr::In { field, values } => values
            .iter()
            .any(is_principal_marker)
            .then(|| field.clone()),
        FilterExpr::Exists { .. } | FilterExpr::OlderThan { .. } => None,
        FilterExpr::And { exprs } | FilterExpr::Or { exprs } => {
            exprs.iter().find_map(filter_expr_marker_field)
        }
        FilterExpr::Not { expr } => filter_expr_marker_field(expr),
    }
}

/// Whether the expression contains an `olderThan` leaf anywhere — the
/// push-time context gate. `olderThan`'s cutoff is execution-time-relative,
/// so the schema-declared surfaces that would freeze it (`authorize`
/// predicates, partial-index `where` predicates, computed `case` whens)
/// reject it at push, mirroring server `validate_structure`'s authorize walk
/// (via `validate_filter_expr_fields(_, _, _, false)`), DDL's
/// `compile_filter_literal` arm, and `validate_computed_case_whens`.
fn filter_expr_has_older_than(expr: &FilterExpr) -> bool {
    match expr {
        FilterExpr::OlderThan { .. } => true,
        FilterExpr::And { exprs } | FilterExpr::Or { exprs } => {
            exprs.iter().any(filter_expr_has_older_than)
        }
        FilterExpr::Not { expr } => filter_expr_has_older_than(expr),
        _ => false,
    }
}

/// `true` iff `v` is a principal marker: `{"$user": true}` or
/// `{"$email": true}`. Mirrors server `schema::is_principal_marker`.
fn is_principal_marker(v: &Value) -> bool {
    if let Value::Object(map) = v
        && map.len() == 1
    {
        return matches!(map.get("$user").and_then(|x| x.as_bool()), Some(true))
            || matches!(map.get("$email").and_then(|x| x.as_bool()), Some(true));
    }
    false
}

/// The statically-known result kind of a `ValueExpr`, for the computed-field
/// push check. `None` means the result kind varies by input — `Field` (text
/// extraction of any JSON value), `Coalesce`/`Case` (whichever branch wins),
/// and the null / object / array literals whose runtime `validate_doc` check
/// is the only guard. Mirrors server `schema::StaticKind`.
enum StaticKind {
    String,
    Number,
    Int64,
    Boolean,
}

impl StaticKind {
    fn as_str(&self) -> &'static str {
        match self {
            StaticKind::String => "a string",
            StaticKind::Number => "a number",
            StaticKind::Int64 => "an int64",
            StaticKind::Boolean => "a boolean",
        }
    }
}

fn infer_static_kind(ve: &crate::value_expr::ValueExpr) -> Option<StaticKind> {
    use crate::value_expr::{Cast, ValueExpr};
    match ve {
        ValueExpr::Field { .. } | ValueExpr::Coalesce { .. } | ValueExpr::Case { .. } => None,
        ValueExpr::Literal { value } => match value {
            Value::String(_) => Some(StaticKind::String),
            Value::Number(_) => Some(StaticKind::Number),
            Value::Bool(_) => Some(StaticKind::Boolean),
            Value::Null | Value::Object(_) | Value::Array(_) => None,
        },
        ValueExpr::Concat { .. }
        | ValueExpr::Lower { .. }
        | ValueExpr::Upper { .. }
        | ValueExpr::Trim { .. }
        | ValueExpr::Cast {
            to: Cast::ToString, ..
        } => Some(StaticKind::String),
        ValueExpr::Add { .. }
        | ValueExpr::Sub { .. }
        | ValueExpr::Mul { .. }
        | ValueExpr::Div { .. }
        | ValueExpr::Cast {
            to: Cast::ToNumber, ..
        }
        | ValueExpr::Now => Some(StaticKind::Number),
        // RT-164: `toInt64` exists precisely to fill int64 fields — its
        // result is an integer-backed JSON number the stamp normalizes to the
        // decimal-string wire form, so it classifies as the Int64 kind (NOT
        // Number, which no int64 field accepts).
        ValueExpr::Cast {
            to: Cast::ToInt64, ..
        } => Some(StaticKind::Int64),
        ValueExpr::Cast {
            to: Cast::ToBoolean,
            ..
        } => Some(StaticKind::Boolean),
    }
}

/// Push-time schema validation — the TTL, `updatedAtField`,
/// `autoIncrementField`, and index-field rules of server `schema::validate`
/// (`schema.rs::validate_indexes` + `validate_ttl` + `validate_updated_at` +
/// `validate_auto_increment`), so an
/// in-memory `push_schema` rejects with `SCHEMA_VIOLATION` what the live
/// server 422s: index fields must be declared and indexable, search indexes
/// must cover text fields, a TTL must name a numeric field carrying a
/// single-field, non-unique, non-partial btree index, `updatedAtField`
/// must name a declared number/int64 field distinct from `ttl.field`, and
/// `autoIncrementField` must name a declared int64 field distinct from both.
/// This is deliberately a subset — identifier formats, owner/collaborator
/// fields, defaults, and `onDelete` shapes stay server-side.
/// `SchemaDef` is now a `par_rt_db_core::schema` type (ARC-004), so this
/// in-memory-engine-only subset of push validation (an inherent `impl` is
/// forbidden on a foreign type by the orphan rule) moves to an extension
/// trait. Bring it into scope alongside `SchemaDef` to keep `.validate()`.
pub trait InMemorySchemaValidateExt {
    /// Validates TTL and index-field rules (see the trait docs) — called by
    /// [`InMemoryRtDbClient::push_schema`] before the destructive-change check.
    fn validate(&self) -> Result<(), RtDbError>;
}

impl InMemorySchemaValidateExt for SchemaDef {
    fn validate(&self) -> Result<(), RtDbError> {
        for (table_name, table) in &self.tables {
            // Per-field write constraints (server `validate_constraints`):
            // push-time rejection of misapplied entries / invalid regexes,
            // first on the table — matching the ts-client's
            // `validateConstraints` call order in `pushSchema`.
            super::validate::validate_constraints(table_name, table)?;
            for field_type in table.fields.values() {
                validate_field_type(field_type)?;
            }
            // `olderThan` context gate for `authorize` (server
            // `validate_structure`'s `validate_filter_expr_fields(authorize,
            // _, true, false)` call): an authorize predicate is evaluated per
            // write per principal, and an execution-time-relative cutoff has
            // no meaning on that surface — SCHEMA_VIOLATION, same as the
            // server's push-time rejection.
            if let Some(authorize) = &table.authorize
                && filter_expr_has_older_than(authorize)
            {
                return Err(RtDbError::new(
                    ErrorCode::SchemaViolation,
                    "olderThan filter is only allowed in patchByQuery/deleteByQuery filters",
                ));
            }
            let mut index_names = HashSet::new();
            for index in table.indexes.iter() {
                if !index_names.insert(index.name.to_lowercase()) {
                    return Err(RtDbError::new(
                        ErrorCode::SchemaViolation,
                        format!(
                            "table '{table_name}' has duplicate index name '{}' (case-insensitive)",
                            index.name
                        ),
                    ));
                }
                // A partial-index `where` predicate is baked into DDL as a
                // literal — an execution-time-relative cutoff has no static
                // meaning there (the server rejects it in
                // `compile_filter_literal`, BAD_REQUEST).
                if let Some(pred) = &index.r#where
                    && filter_expr_has_older_than(pred)
                {
                    return Err(RtDbError::new(
                        ErrorCode::BadRequest,
                        "olderThan filter is not allowed in a partial-index predicate",
                    ));
                }
                if let Some(pred) = &index.r#where {
                    let mut unknown: Option<String> = None;
                    crate::value_expr::walk_filter_expr_fields(pred, &mut |f| {
                        if unknown.is_none() && !table.fields.contains_key(f) {
                            unknown = Some(f.to_string());
                        }
                    });
                    if let Some(field) = unknown {
                        return Err(RtDbError::new(
                            ErrorCode::BadRequest,
                            format!("filter references unknown field '{field}'"),
                        ));
                    }
                }
                if index.fields.is_empty() {
                    return Err(RtDbError::new(
                        ErrorCode::SchemaViolation,
                        format!(
                            "index '{}' on table '{table_name}' has no fields",
                            index.name
                        ),
                    ));
                }
                // A vector index's `fields[0]` is a Vector column, which is not
                // btree-indexable — the server validates vector specs in their
                // own branch and skips the per-field loop below.
                if let Some(vector) = &index.vector {
                    if vector.dimensions > 2000 {
                        return Err(RtDbError::new(
                            ErrorCode::SchemaViolation,
                            format!(
                                "index '{}': a vector index supports at most 2000 dimensions",
                                index.name
                            ),
                        ));
                    }
                    continue;
                }
                // Server `validate_indexes`: Postgres takes 32 index columns,
                // and a non-unique btree also carries `created_at`.
                let limit = if index.search {
                    index.trgm.then_some(32)
                } else if index.unique {
                    Some(32)
                } else {
                    Some(31)
                };
                if let Some(limit) = limit
                    && index.fields.len() > limit
                {
                    return Err(RtDbError::new(
                        ErrorCode::SchemaViolation,
                        format!("index '{}': at most {limit} fields", index.name),
                    ));
                }
                let mut seen_fields = HashSet::new();
                for field_name in &index.fields {
                    if !seen_fields.insert(field_name.as_str()) {
                        return Err(RtDbError::new(
                            ErrorCode::SchemaViolation,
                            format!(
                                "index '{}' on table '{table_name}' has duplicate field '{field_name}'",
                                index.name
                            ),
                        ));
                    }
                    let field_type = table.fields.get(field_name).ok_or_else(|| {
                        RtDbError::new(
                            ErrorCode::SchemaViolation,
                            format!(
                                "index '{}' on table '{table_name}' references unknown field '{field_name}'",
                                index.name
                            ),
                        )
                    })?;
                    let indexed = index_column_type(field_type)?;
                    if index.search && indexed.pg != PgType::Text {
                        return Err(RtDbError::new(
                            ErrorCode::SchemaViolation,
                            format!(
                                "search index '{}' on table '{table_name}' has non-text field '{field_name}'",
                                index.name
                            ),
                        ));
                    }
                }
            }
            // Server `validate_column_count`: Postgres takes at most 1600 table
            // columns — the four fixed ones, `deleted_at` under soft delete, one
            // per indexed field (a vector index's filter fields) and one
            // generated column per search or vector index.
            let mut indexed_fields: HashSet<&str> = HashSet::new();
            for index in &table.indexes {
                let names = match &index.vector {
                    Some(vector) => vector.filter_fields.as_slice(),
                    None => index.fields.as_slice(),
                };
                indexed_fields.extend(names.iter().map(String::as_str));
            }
            let generated = table
                .indexes
                .iter()
                .filter(|index| index.search || index.vector.is_some())
                .count();
            let columns = 4 + usize::from(table.soft_delete) + indexed_fields.len() + generated;
            if columns > 1600 {
                return Err(RtDbError::new(
                    ErrorCode::SchemaViolation,
                    format!("table '{table_name}': at most 1600 columns (counted {columns})"),
                ));
            }
            if let Some(ttl) = &table.ttl {
                let field_type = table.fields.get(&ttl.field).ok_or_else(|| {
                    RtDbError::new(
                        ErrorCode::SchemaViolation,
                        format!("ttl.field '{}' is not a declared field", ttl.field),
                    )
                })?;
                if !matches!(field_type, FieldType::Number | FieldType::Int64) {
                    return Err(RtDbError::new(
                        ErrorCode::SchemaViolation,
                        format!("ttl.field '{}' must be a number or bigint field", ttl.field),
                    ));
                }
                let has_ttl_index = table.indexes.iter().any(|idx| {
                    !idx.search
                        && idx.vector.is_none()
                        && !idx.unique
                        && idx.r#where.is_none()
                        && idx.fields.len() == 1
                        && idx.fields[0] == ttl.field
                });
                if !has_ttl_index {
                    return Err(RtDbError::new(
                        ErrorCode::SchemaViolation,
                        format!(
                            "ttl.field '{}' requires a single-field, non-unique, non-partial btree index on it",
                            ttl.field
                        ),
                    ));
                }
                if ttl.default_duration_ms.is_some_and(|d| d <= 0) {
                    return Err(RtDbError::new(
                        ErrorCode::SchemaViolation,
                        "ttl.defaultDurationMs must be greater than 0".to_string(),
                    ));
                }
            }
            // `updatedAtField` (FM-36) push validation — the same rules as the
            // server's `validate_updated_at` minus the identifier-format check
            // (identifier formats stay server-side, like the rest of this
            // subset): the field must be declared numeric and differ from
            // `ttl.field` (both stamps write unconditionally; a shared field
            // would silently drop the expiry).
            if let Some(field) = &table.updated_at_field {
                let fty = table.fields.get(field).ok_or_else(|| {
                    RtDbError::new(
                        ErrorCode::SchemaViolation,
                        format!("updatedAtField '{field}' is not a declared field"),
                    )
                })?;
                if !matches!(fty, FieldType::Number | FieldType::Int64) {
                    return Err(RtDbError::new(
                        ErrorCode::SchemaViolation,
                        format!("updatedAtField '{field}' must be a number or bigint field"),
                    ));
                }
                if table.ttl.as_ref().is_some_and(|ttl| &ttl.field == field) {
                    return Err(RtDbError::new(
                        ErrorCode::SchemaViolation,
                        format!(
                            "updatedAtField '{field}' must differ from ttl.field (both stamps write unconditionally; a shared field would drop the expiry)"
                        ),
                    ));
                }
            }
            // `autoIncrementField` (FM-37) push validation — the same rules
            // as the server's `validate_auto_increment` minus the
            // identifier-format check (identifier formats stay server-side,
            // like the rest of this subset): the field must be declared
            // `int64` exactly (the counter produces int64; a `number` would
            // lose precision) and differ from `ttl.field` and
            // `updatedAtField` (both stamp unconditionally on writes the
            // counter must survive verbatim).
            if let Some(field) = &table.auto_increment_field {
                let fty = table.fields.get(field).ok_or_else(|| {
                    RtDbError::new(
                        ErrorCode::SchemaViolation,
                        format!("autoIncrementField '{field}' is not a declared field"),
                    )
                })?;
                if !matches!(fty, FieldType::Int64) {
                    return Err(RtDbError::new(
                        ErrorCode::SchemaViolation,
                        format!("autoIncrementField '{field}' must be an int64 field"),
                    ));
                }
                if table.ttl.as_ref().is_some_and(|ttl| &ttl.field == field) {
                    return Err(RtDbError::new(
                        ErrorCode::SchemaViolation,
                        format!(
                            "autoIncrementField '{field}' must differ from ttl.field (the ttl reaper would delete counter rows)"
                        ),
                    ));
                }
                if table
                    .updated_at_field
                    .as_ref()
                    .is_some_and(|at| at == field)
                {
                    return Err(RtDbError::new(
                        ErrorCode::SchemaViolation,
                        format!(
                            "autoIncrementField '{field}' must differ from updatedAtField (the timestamp would overwrite the counter on every write)"
                        ),
                    ));
                }
            }
            // Computed-field rules (ENH-028) — BAD_REQUEST, not
            // SCHEMA_VIOLATION (see `validate_computed`'s docs).
            validate_computed(table_name, table)?;
        }
        Ok(())
    }
}

/// The structure rules of server `schema::validate_field_type`: no `optional`
/// directly in `optional` and no `union` without variants, at any depth.
fn validate_field_type(ty: &FieldType) -> Result<(), RtDbError> {
    let violation = |message: &str| Err(RtDbError::new(ErrorCode::SchemaViolation, message));
    match ty {
        FieldType::Optional { inner } if matches!(**inner, FieldType::Optional { .. }) => {
            violation("optional cannot directly wrap another optional")
        }
        FieldType::Optional { inner } => validate_field_type(inner),
        FieldType::Union { variants } if variants.is_empty() => {
            violation("union must have at least one variant")
        }
        FieldType::Union { variants } => variants.iter().try_for_each(validate_field_type),
        FieldType::Array { element } => validate_field_type(element),
        FieldType::Object { fields } => fields.values().try_for_each(validate_field_type),
        FieldType::Record { value } => validate_field_type(value),
        _ => Ok(()),
    }
}

/// Push-time `onDelete` validation — the port of server
/// `schema::validate_on_delete` (FM-33) the ts/go/kotlin/swift/python engines
/// already mirror. An action is legal only on a top-level `id` field (or one
/// `optional` wrapping it — deeper nesting has no well-defined "the ref
/// field" to index or null), `setNull` requires the optional wrapper (the
/// cleared doc must stay valid), the referencing field needs a single-field,
/// non-unique, non-partial btree index (the cascade lookup must be an index
/// scan, and a partial `where` could hide children), and the referenced
/// table must exist in the same schema. Self-reference is legal. Called from
/// `push_schema` after [`InMemorySchemaValidateExt::validate`].
pub(super) fn validate_on_delete(schema: &SchemaDef) -> Result<(), RtDbError> {
    for (table_name, table) in &schema.tables {
        for (field_name, field_ty) in &table.fields {
            let mut decl: Option<(&String, OnDeleteAction)> = None;
            let mut is_optional = false;
            match field_ty {
                FieldType::Id {
                    table,
                    on_delete: Some(action),
                } => decl = Some((table, *action)),
                FieldType::Optional { inner } => {
                    is_optional = true;
                    if let FieldType::Id {
                        table,
                        on_delete: Some(action),
                    } = inner.as_ref()
                    {
                        decl = Some((table, *action));
                    }
                }
                _ => {}
            }
            let Some((ref_table, action)) = decl else {
                if field_has_nested_on_delete(field_ty) {
                    return Err(RtDbError::new(
                        ErrorCode::SchemaViolation,
                        format!(
                            "field '{field_name}' on table '{table_name}': onDelete is legal only on a top-level id or optional-id field"
                        ),
                    ));
                }
                continue;
            };
            if action == OnDeleteAction::SetNull && !is_optional {
                return Err(RtDbError::new(
                    ErrorCode::SchemaViolation,
                    format!(
                        "field '{field_name}' on table '{table_name}': onDelete 'setNull' requires the id field to be optional"
                    ),
                ));
            }
            let has_ref_index = table.indexes.iter().any(|idx| {
                !idx.search
                    && idx.vector.is_none()
                    && !idx.unique
                    && idx.r#where.is_none()
                    && idx.fields.len() == 1
                    && idx.fields[0] == *field_name
            });
            if !has_ref_index {
                return Err(RtDbError::new(
                    ErrorCode::SchemaViolation,
                    format!(
                        "onDelete field '{field_name}' on table '{table_name}' requires a single-field, non-unique, non-partial btree index on it"
                    ),
                ));
            }
            let _ = ref_table;
        }
    }
    // Second pass (whole-schema access): every top-level `onDelete` id field
    // must reference a table declared in this schema.
    for (table_name, table) in &schema.tables {
        for (field_name, field_ty) in &table.fields {
            let ref_table = match field_ty {
                FieldType::Id {
                    table,
                    on_delete: Some(_),
                } => Some(table),
                FieldType::Optional { inner } => match inner.as_ref() {
                    FieldType::Id {
                        table,
                        on_delete: Some(_),
                    } => Some(table),
                    _ => None,
                },
                _ => None,
            };
            if let Some(ref_table) = ref_table
                && !schema.tables.contains_key(ref_table)
            {
                return Err(RtDbError::new(
                    ErrorCode::SchemaViolation,
                    format!(
                        "onDelete field '{field_name}' on table '{table_name}' references unknown table '{ref_table}'"
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// Whether any `Id` variant reachable through the type's compositors carries
/// an `onDelete` action — the probe behind the FM-33 rule that confines
/// `onDelete` to the two legal top-level shapes.
fn field_has_nested_on_delete(ty: &FieldType) -> bool {
    match ty {
        FieldType::Id { on_delete, .. } => on_delete.is_some(),
        FieldType::Optional { inner }
        | FieldType::Array { element: inner }
        | FieldType::Record { value: inner } => field_has_nested_on_delete(inner),
        FieldType::Union { variants } => variants.iter().any(field_has_nested_on_delete),
        FieldType::Object { fields } => fields.values().any(field_has_nested_on_delete),
        _ => false,
    }
}

/// The server rebuilds every partial index whose predicate reads a retyped
/// field, so each predicate's literals must fit the new type.
#[cfg(feature = "admin")]
fn check_predicates_fit(t: &TableDef, table: &str, field: &str) -> Result<(), RtDbError> {
    let unfit: Vec<&str> = t
        .indexes
        .iter()
        .filter(|ix| !ix.search && ix.vector.is_none())
        .filter(|ix| {
            ix.r#where.as_ref().is_some_and(|pred| {
                let mut reads = false;
                crate::value_expr::walk_filter_expr_fields(pred, &mut |f| reads |= f == field);
                reads && super::validate::validate_filter(pred, t).is_err()
            })
        })
        .map(|ix| ix.name.as_str())
        .collect();
    if unfit.is_empty() {
        return Ok(());
    }
    Err(RtDbError::new(
        ErrorCode::BadRequest,
        format!(
            "drop index '{}' before changing the type of field '{table}.{field}'",
            unfit.join("', '")
        ),
    ))
}

/// `node` with every principal marker replaced by a sample string.
#[cfg(feature = "admin")]
fn with_sample_principal(node: Value) -> Value {
    match node {
        Value::Array(items) => items.into_iter().map(with_sample_principal).collect(),
        Value::Object(map)
            if map.len() == 1 && (map.contains_key("$user") || map.contains_key("$email")) =>
        {
            Value::String("sample".to_string())
        }
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(key, value)| (key, with_sample_principal(value)))
                .collect(),
        ),
        other => other,
    }
}

/// A user scan checks `authorize` against the field types, so a literal that no
/// longer fits would fail every scan.
#[cfg(feature = "admin")]
fn check_authorize_fits(t: &TableDef, table: &str, field: &str) -> Result<(), RtDbError> {
    let Some(rule) = &t.authorize else {
        return Ok(());
    };
    let mut reads = false;
    crate::value_expr::walk_filter_expr_fields(rule, &mut |f| reads |= f == field);
    if !reads {
        return Ok(());
    }
    let sampled = serde_json::to_value(rule)
        .and_then(|raw| serde_json::from_value(with_sample_principal(raw)))
        .map_err(|e| RtDbError::new(ErrorCode::Internal, e.to_string()))?;
    super::validate::validate_filter(&sampled, t).map_err(|_| {
        RtDbError::new(
            ErrorCode::BadRequest,
            format!(
                "cannot change the type of field '{table}.{field}': the authorize predicate \
                 would no longer fit it (amend authorize first)"
            ),
        )
    })
}
