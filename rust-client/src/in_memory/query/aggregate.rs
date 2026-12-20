//! `aggregate` terminal: multi-op and legacy single-op aggregation, grouped
//! result finishing (`having`, `MAX_TAKE` cap).

use super::*;

impl InMemoryRtDbClient {
    /// `aggregate` terminal: <OP> over the index field after the eq prefix
    /// (groupBy: group by that field, aggregate the next). Ports ts
    /// `executeQuery` :1391-1462 and the server's aggregate arm. Null agg
    /// values are skipped (SQL SUM/AVG/MIN/MAX ignore NULL); an empty scalar
    /// set yields null, an empty group yields a null `value`. Group count is
    /// capped by MAX_TAKE.
    /// `aggregate` terminal: <OP> over the index field after the eq prefix
    /// (groupBy: group by that field, aggregate the next). Ports ts
    /// `executeQuery` :1391-1462 and the server's aggregate arm. Null agg
    /// values are skipped (SQL SUM/AVG/MIN/MAX ignore NULL); an empty scalar
    /// set yields null, an empty group yields a null `value`. Group count is
    /// capped by MAX_TAKE.
    pub(super) fn execute_aggregate_terminal(
        &self,
        agg: &crate::wire::AggregateSpec,
        table_def: &TableDef,
        index_def: Option<&IndexDef>,
        typed_eq: &[Value],
        filtered: &[StoredRow],
    ) -> Result<Value, RtDbError> {
        let idx = index_def.ok_or_else(|| {
            RtDbError::new(
                ErrorCode::BadRequest,
                "aggregate requires an index field beyond the eq prefix",
            )
        })?;
        let eq_len = typed_eq.len();

        // Server parity: exactly one of `op` (legacy scalar) or `aggregates`
        // (wire-v2 alias map) must be set — both is BadRequest.
        if agg.op.is_some() && agg.aggregates.is_some() {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                "aggregate op and aggregates are mutually exclusive",
            ));
        }

        // Wire-v2 multi-operation and explicit composite groupBy support.
        if agg.aggregates.is_some() || matches!(agg.group_by, crate::wire::GroupBy::Fields(_)) {
            return self.aggregate_multi_op(agg, idx, eq_len, table_def, filtered);
        }
        self.aggregate_legacy(agg, idx, eq_len, table_def, filtered)
    }

    /// Wire-v2 arm: an `aggregates` alias map (or a legacy `op` combined with
    /// an explicit composite `groupBy` field list). Optionally grouped;
    /// grouped output is `{keys, values}` objects sorted by key, capped by
    /// MAX_TAKE.
    fn aggregate_multi_op(
        &self,
        agg: &crate::wire::AggregateSpec,
        idx: &IndexDef,
        eq_len: usize,
        table_def: &TableDef,
        filtered: &[StoredRow],
    ) -> Result<Value, RtDbError> {
        let ops: Vec<(String, AggregateOp)> = if let Some(map) = &agg.aggregates {
            map.iter().map(|(alias, op)| (alias.clone(), *op)).collect()
        } else {
            let op = agg.op.ok_or_else(|| {
                RtDbError::new(ErrorCode::BadRequest, "aggregate requires op or aggregates")
            })?;
            let alias = match op {
                AggregateOp::Sum => "sum",
                AggregateOp::Avg => "avg",
                AggregateOp::Min => "min",
                AggregateOp::Max => "max",
                AggregateOp::Count => "count",
            };
            vec![(alias.to_string(), op)]
        };
        let group_fields: Vec<String> = match &agg.group_by {
            crate::wire::GroupBy::Bool(false) => Vec::new(),
            crate::wire::GroupBy::Bool(true) => {
                idx.fields.get(eq_len).cloned().into_iter().collect()
            }
            crate::wire::GroupBy::Fields(fields) => fields.clone(),
        };
        if matches!(agg.group_by, crate::wire::GroupBy::Fields(_)) && group_fields.is_empty() {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                "aggregate groupBy list must not be empty",
            ));
        }
        for field in &group_fields {
            let position = idx.fields.iter().position(|candidate| candidate == field);
            if position.is_none_or(|position| position < eq_len) {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    format!(
                        "aggregate groupBy field '{field}' is not available after the eq prefix"
                    ),
                ));
            }
        }
        let agg_field = ops
            .iter()
            .any(|(_, op)| !matches!(op, AggregateOp::Count))
            .then(|| {
                idx.fields
                    .iter()
                    .skip(eq_len)
                    .find(|field| !group_fields.contains(field))
                    .cloned()
            })
            .flatten();
        if ops.iter().any(|(_, op)| !matches!(op, AggregateOp::Count)) && agg_field.is_none() {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                "aggregate requires an index field outside the groupBy list",
            ));
        }
        let agg_pg = agg_field
            .as_deref()
            .and_then(|field| table_def.fields.get(field))
            .and_then(|ty| index_column_type(ty).ok())
            .map(|it| it.pg)
            .unwrap_or(PgType::Text);
        let numeric_agg = matches!(agg_pg, PgType::Number | PgType::Int64);
        let eval = |op: AggregateOp, values: &[Value]| -> Result<Value, RtDbError> {
            if matches!(op, AggregateOp::Count) {
                Ok(Value::Number(serde_json::Number::from(values.len() as i64)))
            } else if values.is_empty() {
                Ok(Value::Null)
            } else {
                apply_aggregate(op, values, agg_pg)
            }
        };
        if group_fields.is_empty() {
            finish_groups(agg, Vec::new(), true, false)?;
            let values = agg_field
                .as_deref()
                .map(|field| {
                    filtered
                        .iter()
                        .filter_map(|row| row.doc.get(field))
                        .filter(|value| !value.is_null())
                        .cloned()
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            let mut object = Map::new();
            for (alias, op) in ops {
                object.insert(alias, eval(op, &values)?);
            }
            return Ok(Value::Object(object));
        }
        let mut groups: HashMap<String, (Vec<Value>, Vec<StoredRow>)> = HashMap::new();
        for row in filtered {
            let keys = group_fields
                .iter()
                .map(|field| row.doc.get(field).cloned().unwrap_or(Value::Null))
                .collect::<Vec<_>>();
            groups
                .entry(
                    keys.iter()
                        .map(Value::to_string)
                        .collect::<Vec<_>>()
                        .join("\\u{1f}"),
                )
                .or_insert_with(|| (keys, Vec::new()))
                .1
                .push(row.clone());
        }
        // Per-key-column comparison domain (RT-105): an int64 group column's
        // keys are decimal STRINGS on the wire but order NUMERICALLY, the way
        // the server's `ORDER BY <raw col>` keeps numeric order before the
        // `::text` key projection — and the way the ts engine's `groupRows`
        // sorts per-field. Hardcoding text here sorted "10" before "2".
        let key_pgs: Vec<PgType> = group_fields
            .iter()
            .map(|field| {
                table_def
                    .fields
                    .get(field)
                    .and_then(|ty| index_column_type(ty).ok())
                    .map(|it| it.pg)
                    .unwrap_or(PgType::Text)
            })
            .collect();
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
                let mut values = std::collections::BTreeMap::new();
                for (alias, op) in &ops {
                    let items = if matches!(op, AggregateOp::Count) {
                        Vec::new()
                    } else {
                        agg_field
                            .as_deref()
                            .map(|field| {
                                rows.iter()
                                    .filter_map(|row| row.doc.get(field))
                                    .filter(|value| !value.is_null())
                                    .cloned()
                                    .collect::<Vec<_>>()
                            })
                            .unwrap_or_default()
                    };
                    let value = if matches!(op, AggregateOp::Count) {
                        Value::Number(serde_json::Number::from(rows.len() as i64))
                    } else {
                        eval(*op, &items)?
                    };
                    values.insert(alias.clone(), value);
                }
                let mut object = Map::new();
                object.insert("keys".to_string(), Value::Array(keys));
                object.insert(
                    "values".to_string(),
                    serde_json::to_value(values).unwrap_or(Value::Null),
                );
                Ok(Value::Object(object))
            })
            .collect::<Result<Vec<Value>, RtDbError>>()?;
        finish_groups(agg, rows, numeric_agg, true)
    }

    /// Legacy scalar-op arm: one `op` over the index field after the eq
    /// prefix, with the boolean `groupBy` toggle. `count` aggregates matching
    /// rows and consumes no aggregate field (mirrors
    /// `server/src/query.rs::AggregateOp::needs_field`): scalar count is the
    /// number of matching rows (0 if none, never null), grouped count is each
    /// group's size.
    fn aggregate_legacy(
        &self,
        agg: &crate::wire::AggregateSpec,
        idx: &IndexDef,
        eq_len: usize,
        table_def: &TableDef,
        filtered: &[StoredRow],
    ) -> Result<Value, RtDbError> {
        let op = agg.op.ok_or_else(|| {
            RtDbError::new(
                ErrorCode::BadRequest,
                "in-memory aggregate map execution is not yet supported",
            )
        })?;
        let group_by = match &agg.group_by {
            crate::wire::GroupBy::Bool(value) => *value,
            crate::wire::GroupBy::Fields(_) => {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    "in-memory composite groupBy execution is not yet supported",
                ));
            }
        };
        if matches!(op, AggregateOp::Count) {
            return self.legacy_count(agg, group_by, idx, eq_len, table_def, filtered);
        }
        let (group_field, agg_field) = if group_by {
            if eq_len + 1 >= idx.fields.len() {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    "aggregate groupBy requires two index fields beyond the eq prefix",
                ));
            }
            (
                Some(idx.fields[eq_len].as_str()),
                idx.fields[eq_len + 1].as_str(),
            )
        } else {
            if eq_len >= idx.fields.len() {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    "aggregate requires an index field beyond the eq prefix",
                ));
            }
            (None, idx.fields[eq_len].as_str())
        };
        let agg_field_pg = table_def
            .fields
            .get(agg_field)
            .and_then(|ty| index_column_type(ty).ok())
            .map(|it| it.pg)
            .unwrap_or(PgType::Text);
        let op_name = match op {
            AggregateOp::Sum => "sum",
            AggregateOp::Avg => "avg",
            AggregateOp::Min => "min",
            AggregateOp::Max => "max",
            // Count returns early above; this arm is unreachable but keeps
            // the match exhaustive as the enum grows.
            AggregateOp::Count => "count",
        };
        if matches!(op, AggregateOp::Sum | AggregateOp::Avg)
            && !matches!(agg_field_pg, PgType::Number | PgType::Int64)
        {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!("aggregate op {op_name} requires a numeric index field"),
            ));
        }
        if let Some(group_field) = group_field {
            let group_field_pg = table_def
                .fields
                .get(group_field)
                .and_then(|ty| index_column_type(ty).ok())
                .map(|it| it.pg)
                .unwrap_or(PgType::Text);
            // Group rows by `group_field`, preserving first-seen order; sort
            // by key ascending after, for parity with the server's
            // `ORDER BY k`. Rows missing the group field form one null group
            // (the server's GROUP BY includes the SQL NULL group; the sort
            // places it last, matching Postgres NULLS LAST).
            let mut groups: Vec<(Value, Vec<Value>)> = Vec::new();
            let mut group_index: HashMap<String, usize> = HashMap::new();
            for row in filtered {
                let k = row.doc.get(group_field).cloned().unwrap_or(Value::Null);
                let key = k.to_string();
                let i = match group_index.get(&key).copied() {
                    Some(i) => i,
                    None => {
                        let i = groups.len();
                        group_index.insert(key, i);
                        groups.push((k.clone(), Vec::new()));
                        i
                    }
                };
                if let Some(v) = row.doc.get(agg_field)
                    && !v.is_null()
                {
                    groups[i].1.push(v.clone());
                }
            }
            let mut out: Vec<Value> = groups
                .into_iter()
                .map(|(k, vs)| -> Result<Value, RtDbError> {
                    let value = if vs.is_empty() {
                        Value::Null
                    } else {
                        apply_aggregate(op, &vs, agg_field_pg)?
                    };
                    let mut obj = Map::new();
                    obj.insert("key".to_string(), k);
                    obj.insert("value".to_string(), value);
                    Ok(Value::Object(obj))
                })
                .collect::<Result<Vec<Value>, RtDbError>>()?;
            out.sort_by(|a, b| compare_index_values(&a["key"], &b["key"], group_field_pg));
            let numeric = matches!(agg_field_pg, PgType::Number | PgType::Int64);
            return finish_groups(agg, out, numeric, true);
        }
        finish_groups(agg, Vec::new(), true, false)?;
        // Scalar aggregate.
        let values: Vec<Value> = filtered
            .iter()
            .filter_map(|row| row.doc.get(agg_field))
            .filter(|v| !v.is_null())
            .cloned()
            .collect();
        if values.is_empty() {
            return Ok(Value::Null);
        }
        apply_aggregate(op, &values, agg_field_pg)
    }

    /// Legacy `count`: grouped count emits one `{key, value: <group size>}`
    /// row per group (sorted ascending, NULL group last, capped by MAX_TAKE);
    /// scalar count is the number of matching rows.
    fn legacy_count(
        &self,
        agg: &crate::wire::AggregateSpec,
        group_by: bool,
        idx: &IndexDef,
        eq_len: usize,
        table_def: &TableDef,
        filtered: &[StoredRow],
    ) -> Result<Value, RtDbError> {
        if !group_by {
            finish_groups(agg, Vec::new(), true, false)?;
            return Ok(Value::Number(serde_json::Number::from(
                filtered.len() as i64
            )));
        }
        let group_field = idx.fields.get(eq_len).ok_or_else(|| {
            RtDbError::new(
                ErrorCode::BadRequest,
                "aggregate groupBy requires an index field beyond the eq prefix",
            )
        })?;
        let group_field_pg = table_def
            .fields
            .get(group_field.as_str())
            .and_then(|ty| index_column_type(ty).ok())
            .map(|it| it.pg)
            .unwrap_or(PgType::Text);
        let mut groups: Vec<(Value, u64)> = Vec::new();
        let mut group_index: HashMap<String, usize> = HashMap::new();
        for row in filtered {
            // Rows missing the group field form one null group (the
            // server's GROUP BY includes the SQL NULL group; the sort
            // below places it last, matching Postgres NULLS LAST).
            let k = row
                .doc
                .get(group_field.as_str())
                .cloned()
                .unwrap_or(Value::Null);
            let key = k.to_string();
            let i = match group_index.get(&key).copied() {
                Some(i) => i,
                None => {
                    let i = groups.len();
                    group_index.insert(key, i);
                    groups.push((k.clone(), 0));
                    i
                }
            };
            groups[i].1 += 1;
        }
        let mut out: Vec<Value> = groups
            .into_iter()
            .map(|(k, count)| {
                let mut obj = Map::new();
                obj.insert("key".to_string(), k);
                obj.insert(
                    "value".to_string(),
                    Value::Number(serde_json::Number::from(count)),
                );
                Value::Object(obj)
            })
            .collect();
        out.sort_by(|a, b| compare_index_values(&a["key"], &b["key"], group_field_pg));
        finish_groups(agg, out, true, true)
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
    let bad = |msg: String| RtDbError::new(ErrorCode::BadRequest, msg);
    if let Some(having) = &agg.having {
        if !grouped {
            return Err(bad("aggregate having requires groupBy".into()));
        }
        if having.is_empty() {
            return Err(bad("aggregate having must not be empty".into()));
        }
        let single = agg.op.map(|op| match op {
            AggregateOp::Sum => "sum",
            AggregateOp::Avg => "avg",
            AggregateOp::Min => "min",
            AggregateOp::Max => "max",
            AggregateOp::Count => "count",
        });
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
