//! Index-value typing and encoding for the in-memory query engine: the
//! `FieldType` -> Postgres column type mapping, index-value coercion and
//! comparison, aggregate folding, and the stored-row / unique-key helpers.
//! Pure move out of `query/mod.rs` (ARC-306); behavior unchanged.

use super::super::*;

/// Lowercase camelCase type tag for a [`FieldType`] — used in error messages
/// (mirrors `typeTag` in `ts-client/src/in_memory.ts:267-269` and the serde tag
/// on [`FieldType`]).
pub fn type_tag(ty: &FieldType) -> &'static str {
    match ty {
        FieldType::String => "string",
        FieldType::Number => "number",
        FieldType::Boolean => "boolean",
        FieldType::Null => "null",
        FieldType::Id { .. } => "id",
        FieldType::Literal { .. } => "literal",
        FieldType::Optional { .. } => "optional",
        FieldType::Union { .. } => "union",
        FieldType::Array { .. } => "array",
        FieldType::Object { .. } => "object",
        FieldType::Int64 => "int64",
        FieldType::Bytes => "bytes",
        FieldType::Any => "any",
        FieldType::Record { .. } => "record",
        FieldType::Vector { .. } => "vector",
    }
}

/// Indexed-column storage type, mirroring server `indexed_column_type` and the
/// TS `IndexedType` (`ts-client/src/in_memory.ts:43-49`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgType {
    /// String-backed indexed values.
    Text,
    /// `f64`-backed indexed values.
    Number,
    /// Boolean indexed values.
    Boolean,
    /// 64-bit integer indexed values (wire-encoded as strings).
    Int64,
}

/// Shape returned by [`index_column_type`]: the storage type plus whether the
/// source field was wrapped in `Optional` (so callers can let null sort).
#[derive(Debug, Clone, Copy)]
pub struct IndexedType {
    /// The storage type used for comparison/cursor encoding.
    pub pg: PgType,
    /// Whether the source field was `Optional` (nulls sort first).
    pub nullable: bool,
}

/// Indexable column type — a port of server `schema::indexed_column_type` and
/// the TS `indexColumnType` (`ts-client/src/in_memory.ts:271-298`). Returns
/// SCHEMA_VIOLATION for non-indexable types.
pub fn index_column_type(ty: &FieldType) -> Result<IndexedType, RtDbError> {
    let pg = match ty {
        FieldType::String | FieldType::Id { .. } => PgType::Text,
        FieldType::Number => PgType::Number,
        FieldType::Boolean => PgType::Boolean,
        FieldType::Int64 => PgType::Int64,
        FieldType::Literal {
            value: Value::String(_),
        } => PgType::Text,
        FieldType::Literal { .. } => {
            return Err(RtDbError::new(
                ErrorCode::SchemaViolation,
                format!("field type '{}' is not indexable", type_tag(ty)),
            ));
        }
        FieldType::Union { variants } => {
            // The server requires a NON-empty all-string-literal union
            // (`is_string_literal_union` rejects `variants.is_empty()`); an
            // empty `iter().all(...)` is vacuously true, so guard the length.
            if !variants.is_empty()
                && variants.iter().all(|v| {
                    matches!(
                        v,
                        FieldType::Literal {
                            value: Value::String(_)
                        }
                    )
                })
            {
                PgType::Text
            } else {
                return Err(RtDbError::new(
                    ErrorCode::SchemaViolation,
                    format!("field type '{}' is not indexable", type_tag(ty)),
                ));
            }
        }
        FieldType::Optional { inner } => {
            let inner_ty = index_column_type(inner)?;
            return Ok(IndexedType {
                pg: inner_ty.pg,
                nullable: true,
            });
        }
        _ => {
            return Err(RtDbError::new(
                ErrorCode::SchemaViolation,
                format!("field type '{}' is not indexable", type_tag(ty)),
            ));
        }
    };
    Ok(IndexedType {
        pg,
        nullable: false,
    })
}

/// Type-checks an eq/range bind value, mirroring server `eq_bind_for` and the
/// TS `coerceIndexValue` (`ts-client/src/in_memory.ts:301-324`). Returns the
/// value in its stored form: an int64 bind becomes its canonical decimal
/// string, every other value is returned unchanged.
pub fn coerce_index_value(
    table: &TableDef,
    field_name: &str,
    value: &Value,
) -> Result<Value, RtDbError> {
    let field_ty = table.fields.get(field_name).ok_or_else(|| {
        RtDbError::new(
            ErrorCode::Internal,
            format!("index references unknown field '{field_name}'"),
        )
    })?;
    let indexed = index_column_type(field_ty)?;
    match indexed.pg {
        PgType::Text => {
            // Postgres text cannot carry U+0000; reject at the bind seam
            // (adversarial round 1 RT-012).
            if let Some(s) = value.as_str() {
                if s.contains('\0') {
                    return Err(RtDbError::new(
                        ErrorCode::BadRequest,
                        "eq value contains NUL (U+0000), which Postgres text/jsonb cannot store",
                    ));
                }
            } else {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    "eq value must be a string",
                ));
            }
        }
        PgType::Number => {
            if !value.is_number() {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    "eq value must be a number",
                ));
            }
        }
        PgType::Boolean => {
            if !value.is_boolean() {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    "eq value must be a boolean",
                ));
            }
        }
        PgType::Int64 => {
            // RT-002: an integral JSON number is accepted too, matching the
            // server's `eq_bind_for` and the unindexed jsonb path.
            let number = value
                .as_str()
                .and_then(parse_canonical_i64)
                .or_else(|| value.as_i64())
                .or_else(|| {
                    value
                        .as_f64()
                        .filter(|f| f.fract() == 0.0 && f.abs() <= 9_007_199_254_740_992.0)
                        .map(|f| f as i64)
                });
            let Some(number) = number else {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    "eq value must be an int64 string or integer number",
                ));
            };
            return Ok(Value::String(number.to_string()));
        }
    }
    Ok(value.clone())
}

/// Null-sorting comparison for one index sort key. Mirrors `compareIndexValues`
/// (`ts-client/src/in_memory.ts:329-350`): numbers compare numerically, strings
/// lexicographically, booleans as `false < true`; nulls sort last (asc) / first
/// (desc, via the caller flipping the result). Mixed types fall back to
/// [`Ordering::Equal`](std::cmp::Ordering) — indexed columns are single-type by schema, so this is
/// unreachable in practice.
///
/// `pg` selects the comparison domain. `PgType::Int64` parses the decimal
/// string to `i64` so int64 index values sort/range numerically (3 < 20 < 100)
/// rather than lexicographically (100 < 20 < 3); the on-the-wire representation
/// stays a string, so eq remains structural equality on the `Value`.
pub fn compare_index_values(a: &Value, b: &Value, pg: PgType) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let a_null = a.is_null();
    let b_null = b.is_null();
    if a_null && b_null {
        return Ordering::Equal;
    }
    if a_null {
        return Ordering::Greater;
    }
    if b_null {
        return Ordering::Less;
    }
    if pg == PgType::Int64 {
        let an = a
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(i64::MIN);
        let bn = b
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(i64::MIN);
        return an.cmp(&bn);
    }
    match (a, b) {
        (Value::Number(an), Value::Number(bn)) => {
            let av = an.as_f64().unwrap_or(f64::NAN);
            let bv = bn.as_f64().unwrap_or(f64::NAN);
            av.partial_cmp(&bv).unwrap_or(Ordering::Equal)
        }
        (Value::String(as_), Value::String(bs_)) => as_.cmp(bs_),
        (Value::Bool(ab), Value::Bool(bb)) => ab.cmp(bb),
        _ => Ordering::Equal,
    }
}

/// Applies one aggregate op over a non-empty slice of values, mirroring the
/// server's SQL semantics and ts `applyAggregate` (`in_memory.ts:432-449`).
/// SUM/AVG reduce numerically (`int64` values are decimal strings → parsed);
/// MIN/MAX pick the smallest/largest per [`compare_index_values`], so a string
/// field's extremes match Postgres lexicographic ordering. Only called on
/// non-empty input — the caller maps an empty set to JSON null. A sum/avg
/// whose double result is non-finite is `BadRequest` (RT-014: the server's
/// Postgres 22003 mapping, "value out of range").
pub fn apply_aggregate(op: AggregateOp, values: &[Value], pg: PgType) -> Result<Value, RtDbError> {
    match op {
        // Exact decimal-string sum over an int64 field — the int64 wire
        // convention the server projects (`OP("col")::text`, exact
        // numeric/bigint digits), where the f64 JSON number silently rounded
        // past 2^53. Values are i64 decimal strings; i128 accumulates any sum
        // the corpus pins, and a sum past ~1.7e38 (beyond the harness's
        // widest integer; the server's `numeric` is unbounded) falls back to
        // the f64 form rather than truncating.
        AggregateOp::Sum if matches!(pg, PgType::Int64) => {
            let mut total: i128 = 0;
            for v in values {
                let addend = v
                    .as_str()
                    .and_then(|s| s.parse::<i64>().ok())
                    .map(i128::from);
                match addend.and_then(|n| total.checked_add(n)) {
                    Some(t) => total = t,
                    None => return f64_aggregate(op, values, pg),
                }
            }
            Ok(Value::String(total.to_string()))
        }
        AggregateOp::Sum | AggregateOp::Avg => f64_aggregate(op, values, pg),
        AggregateOp::Min | AggregateOp::Max => {
            let want_less = matches!(op, AggregateOp::Min);
            let mut best = &values[0];
            for v in &values[1..] {
                let cmp = compare_index_values(v, best, pg);
                if (want_less && cmp == std::cmp::Ordering::Less)
                    || (!want_less && cmp == std::cmp::Ordering::Greater)
                {
                    best = v;
                }
            }
            Ok(best.clone())
        }
        // Count counts rows and is handled by an early return in the aggregate
        // path (it consumes no field); this arm is for exhaustiveness when the
        // helper is called directly — it returns the count of provided values.
        AggregateOp::Count => Ok(Value::Number(serde_json::Number::from(values.len() as i64))),
    }
}

/// The f64 reduction shared by number-field sum/avg, int64 avg (a fractional
/// mean has no int64 representation — documented f64 form), and the
/// beyond-i128 int64-sum fallback. RT-014: a non-finite result (double
/// overflow) mirrors the server's Postgres 22003 mapping — `BadRequest`
/// "value out of range" — where the engines previously emitted JSON null.
fn f64_aggregate(op: AggregateOp, values: &[Value], pg: PgType) -> Result<Value, RtDbError> {
    let sum: f64 = values.iter().filter_map(|v| numeric_value(v, pg)).sum();
    let result = if matches!(op, AggregateOp::Avg) {
        sum / values.len() as f64
    } else {
        sum
    };
    if !result.is_finite() {
        return Err(RtDbError::new(ErrorCode::BadRequest, "value out of range"));
    }
    serde_json::Number::from_f64(result)
        .map(Value::Number)
        .ok_or_else(|| RtDbError::new(ErrorCode::BadRequest, "value out of range"))
}

/// Parses an index value to `f64` for SUM/AVG. `Number` columns are JSON
/// numbers; `int64` columns are decimal strings on the wire and in this harness.
fn numeric_value(v: &Value, pg: PgType) -> Option<f64> {
    match pg {
        PgType::Int64 => v.as_str().and_then(|s| s.parse::<f64>().ok()),
        _ => v.as_f64(),
    }
}

/// Merges a stored row with its system fields — a port of server `merge_doc`
/// and the TS `mergeDoc` (`ts-client/src/in_memory.ts:1154-1156`). The stored
/// `doc` is the user-written payload; system fields (`_id`/`_creationTime`/
/// `_version`) are layered on top at read time so they always reflect the
/// current `StoredRow` identity/history.
pub fn merge_doc(row: &StoredRow) -> Value {
    let mut out = match row.doc.as_object() {
        Some(m) => m.clone(),
        None => Map::new(),
    };
    out.insert("_id".to_string(), Value::String(row.id.clone()));
    out.insert(
        "_creationTime".to_string(),
        Value::Number(serde_json::Number::from(row.created_at)),
    );
    out.insert(
        "_version".to_string(),
        Value::Number(serde_json::Number::from(row.version)),
    );
    Value::Object(out)
}

/// Collect a unique-index collision key from `doc` over the declared `fields`.
/// Returns `Some([&Value; n])` positionally, or `None` if ANY indexed field is
/// absent or null in `doc` — mirroring Postgres UNIQUE, which treats NULLs as
/// distinct (a row with a NULL key column never collides). Used by
/// [`InMemoryRtDbClient::check_unique_indexes`]; the returned key lives only as
/// long as `doc` (the caller compares positionally against another key built
/// from a doc of equal or longer lifetime).
pub(in crate::in_memory) fn collect_index_key<'a>(
    fields: &[String],
    doc: &'a Value,
) -> Option<Vec<&'a Value>> {
    let mut key = Vec::with_capacity(fields.len());
    for field in fields {
        match doc.get(field) {
            Some(v) if !v.is_null() => key.push(v),
            _ => return None,
        }
    }
    Some(key)
}
