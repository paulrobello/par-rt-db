//! `aggregate` terminal: multi-op and legacy single-op aggregation, grouped
//! result finishing (`having`, `MAX_TAKE` cap).

use super::*;

impl InMemoryRtDbClient {
    /// `aggregate` terminal. The operations, group fields and aggregate field
    /// are resolved once with the server's rules (`dsl.rs` `aliased_ops`,
    /// `terminals.rs`), then evaluated in the legacy or wire-v2 result shape.
    /// Null values are skipped (SQL SUM/AVG/MIN/MAX ignore NULL); `count`
    /// counts rows.
    pub(super) fn execute_aggregate_terminal(
        &self,
        agg: &crate::wire::AggregateSpec,
        table_def: &TableDef,
        index_def: Option<&IndexDef>,
        typed_eq: &[Value],
        filtered: &[StoredRow],
    ) -> Result<Value, RtDbError> {
        let ops = aliased_ops(agg)?;
        let eq_len = typed_eq.len();
        let group_fields = group_fields(agg, index_def, eq_len)?;
        let needs_field = ops.iter().any(|(_, op)| !matches!(op, AggregateOp::Count));
        let agg_field: Option<&str> = if needs_field {
            let idx = index_def.ok_or_else(|| {
                bad("aggregate requires an index field beyond the eq prefix".into())
            })?;
            let field = if agg.group_by == crate::wire::GroupBy::Bool(true) {
                idx.fields.get(eq_len + 1).ok_or_else(|| {
                    bad("aggregate groupBy requires two index fields beyond the eq prefix".into())
                })?
            } else {
                idx.fields
                    .iter()
                    .skip(eq_len)
                    .find(|field| !group_fields.contains(field))
                    .ok_or_else(|| {
                        bad("aggregate requires an index field beyond the eq prefix outside the groupBy list".into())
                    })?
            };
            Some(field.as_str())
        } else {
            None
        };
        let pg_of = |field: &str| {
            table_def
                .fields
                .get(field)
                .and_then(|ty| index_column_type(ty).ok())
                .map_or(PgType::Text, |it| it.pg)
        };
        let agg_pg = agg_field.map_or(PgType::Text, pg_of);
        let numeric_agg = matches!(agg_pg, PgType::Number | PgType::Int64);
        if agg_field.is_some() && !numeric_agg {
            for (alias, op) in &ops {
                if matches!(op, AggregateOp::Sum | AggregateOp::Avg) {
                    return Err(bad(format!(
                        "aggregate op {alias} requires a numeric index field"
                    )));
                }
            }
        }
        let eval = |op: AggregateOp, rows: &[&StoredRow]| -> Result<Value, RtDbError> {
            if matches!(op, AggregateOp::Count) {
                return Ok(Value::from(rows.len()));
            }
            let values: Vec<Value> = rows
                .iter()
                .filter_map(|row| agg_field.and_then(|field| row.doc.get(field)))
                .filter(|value| !value.is_null())
                .cloned()
                .collect();
            if values.is_empty() {
                Ok(Value::Null)
            } else {
                apply_aggregate(op, &values, agg_pg)
            }
        };
        // A single `op` with a boolean `groupBy` keeps the legacy shapes: a
        // bare scalar, or `{key, value}` rows.
        let legacy = agg.op.is_some() && matches!(agg.group_by, crate::wire::GroupBy::Bool(_));

        if group_fields.is_empty() {
            finish_groups(agg, Vec::new(), true, false)?;
            let rows: Vec<&StoredRow> = filtered.iter().collect();
            if legacy {
                return eval(ops[0].1, &rows);
            }
            let mut object = Map::new();
            for (alias, op) in ops {
                object.insert(alias, eval(op, &rows)?);
            }
            return Ok(Value::Object(object));
        }

        // Rows missing a group field fall into its null group (the server's
        // GROUP BY includes SQL NULL).
        let mut groups: HashMap<String, (Vec<Value>, Vec<&StoredRow>)> = HashMap::new();
        for row in filtered {
            let keys = group_fields
                .iter()
                .map(|field| row.doc.get(field).cloned().unwrap_or(Value::Null))
                .collect::<Vec<_>>();
            groups
                .entry(
                    keys.iter()
                        .map(value_key)
                        .collect::<Vec<_>>()
                        .join("\u{1f}"),
                )
                .or_insert_with(|| (keys, Vec::new()))
                .1
                .push(row);
        }
        // Per-key-column comparison domain (RT-105): an int64 group column's
        // keys are decimal STRINGS on the wire but order NUMERICALLY, the way
        // the server's `ORDER BY <raw col>` keeps numeric order before the
        // `::text` key projection.
        let key_pgs: Vec<PgType> = group_fields.iter().map(|field| pg_of(field)).collect();
        let mut output = groups.into_values().collect::<Vec<_>>();
        output.sort_by(|a, b| {
            a.0.iter()
                .zip(&b.0)
                .zip(&key_pgs)
                .map(|((left, right), pg)| compare_index_values(left, right, *pg))
                .find(|ordering| *ordering != std::cmp::Ordering::Equal)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        let rows: Vec<Value> = output
            .into_iter()
            .map(|(keys, rows)| -> Result<Value, RtDbError> {
                let mut object = Map::new();
                if legacy {
                    let key = keys.into_iter().next().unwrap_or(Value::Null);
                    object.insert("key".to_string(), key);
                    object.insert("value".to_string(), eval(ops[0].1, &rows)?);
                } else {
                    let mut values = Map::new();
                    for (alias, op) in &ops {
                        values.insert(alias.clone(), eval(*op, &rows)?);
                    }
                    object.insert("keys".to_string(), Value::Array(keys));
                    object.insert("values".to_string(), Value::Object(values));
                }
                Ok(Value::Object(object))
            })
            .collect::<Result<Vec<Value>, RtDbError>>()?;
        // A legacy grouped count is numeric whatever the (absent) field is.
        finish_groups(agg, rows, numeric_agg || (legacy && !needs_field), true)
    }
}

fn bad(msg: String) -> RtDbError {
    RtDbError::new(ErrorCode::BadRequest, msg)
}

fn op_name(op: AggregateOp) -> &'static str {
    match op {
        AggregateOp::Sum => "sum",
        AggregateOp::Avg => "avg",
        AggregateOp::Min => "min",
        AggregateOp::Max => "max",
        AggregateOp::Count => "count",
    }
}

/// The `(alias, op)` pairs to evaluate: exactly one of `op` or `aggregates`,
/// with the server's limits on the map and its aliases.
fn aliased_ops(agg: &crate::wire::AggregateSpec) -> Result<Vec<(String, AggregateOp)>, RtDbError> {
    match (agg.op, &agg.aggregates) {
        (Some(op), None) => Ok(vec![(op_name(op).to_string(), op)]),
        (None, Some(map)) => {
            if map.is_empty() {
                return Err(bad("aggregates must not be empty".into()));
            }
            for alias in map.keys() {
                if alias.is_empty() || alias.len() > 64 {
                    return Err(bad("aggregates alias must be 1-64 characters".into()));
                }
                if !alias.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                    return Err(bad("aggregates alias may contain only [A-Za-z0-9_]".into()));
                }
            }
            Ok(map.iter().map(|(a, o)| (a.clone(), *o)).collect())
        }
        (Some(_), Some(_)) => Err(bad(
            "aggregate op and aggregates are mutually exclusive".into()
        )),
        (None, None) => Err(bad("aggregate requires op or aggregates".into())),
    }
}

/// The group fields named by `groupBy`: none, the index field after the eq
/// prefix, or an explicit list of distinct index fields at or beyond it.
fn group_fields(
    agg: &crate::wire::AggregateSpec,
    index_def: Option<&IndexDef>,
    eq_len: usize,
) -> Result<Vec<String>, RtDbError> {
    let no_field = || bad("aggregate groupBy requires an index field beyond the eq prefix".into());
    match &agg.group_by {
        crate::wire::GroupBy::Bool(false) => Ok(Vec::new()),
        crate::wire::GroupBy::Bool(true) => {
            let field = index_def.and_then(|idx| idx.fields.get(eq_len));
            Ok(vec![field.ok_or_else(no_field)?.clone()])
        }
        crate::wire::GroupBy::Fields(list) => {
            if list.is_empty() {
                return Err(bad("aggregate groupBy list must not be empty".into()));
            }
            let idx = index_def.ok_or_else(no_field)?;
            for (i, field) in list.iter().enumerate() {
                let position = idx.fields.iter().position(|f| f == field);
                if position.is_none_or(|p| p < eq_len) {
                    return Err(bad(format!(
                        "aggregate groupBy field '{field}' is not available after the eq prefix"
                    )));
                }
                if list[..i].contains(field) {
                    return Err(bad(format!(
                        "aggregate groupBy field '{field}' is listed more than once"
                    )));
                }
            }
            Ok(list.clone())
        }
    }
}

/// Finish a grouped aggregate result: apply `agg.having` (dropping failing
/// groups BEFORE the cap), cap at `MAX_TAKE`, and wrap as
/// `{groups, truncated: true}` only when groups were dropped by the cap.
/// `having` on an ungrouped spec is BadRequest (`grouped == false`, rows
/// empty). Rows are `{key, value}` (single op, named by its lowercase op) or
/// `{keys, values}`. Mirrors the server's HAVING + `LIMIT MAX_TAKE + 1`.
fn finish_groups(
    agg: &crate::wire::AggregateSpec,
    mut rows: Vec<Value>,
    numeric_agg: bool,
    grouped: bool,
) -> Result<Value, RtDbError> {
    if let Some(having) = &agg.having {
        if !grouped {
            return Err(bad("aggregate having requires groupBy".into()));
        }
        if having.is_empty() {
            return Err(bad("aggregate having must not be empty".into()));
        }
        let single = agg.op.map(op_name);
        for (name, cmp) in having {
            let op = match (&agg.aggregates, single) {
                (Some(map), _) => map.get(name).copied(),
                (None, Some(single)) if single == name => agg.op,
                _ => None,
            };
            let Some(op) = op else {
                return Err(bad(format!(
                    "aggregate having references unknown aggregate '{name}'"
                )));
            };
            if cmp.bounds().is_empty() {
                return Err(bad(format!(
                    "aggregate having '{name}' needs at least one bound"
                )));
            }
            if !matches!(op, AggregateOp::Count) && !numeric_agg {
                return Err(bad(format!(
                    "aggregate having '{name}' requires a numeric aggregate"
                )));
            }
        }
        rows.retain(|row| {
            having.iter().all(|(name, cmp)| {
                let cell = row
                    .get("values")
                    .and_then(|values| values.get(name))
                    .or_else(|| row.get("value"));
                let number = match cell {
                    Some(Value::Number(n)) => n.as_f64(),
                    Some(Value::String(s)) => s.parse::<f64>().ok(),
                    _ => None,
                };
                number.is_some_and(|n| cmp.matches(n))
            })
        });
    }
    let truncated = rows.len() > MAX_TAKE;
    rows.truncate(MAX_TAKE);
    if truncated {
        let mut object = Map::new();
        object.insert("groups".to_string(), Value::Array(rows));
        object.insert("truncated".to_string(), Value::Bool(true));
        return Ok(Value::Object(object));
    }
    Ok(Value::Array(rows))
}
