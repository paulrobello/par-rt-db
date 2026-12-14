//! Keyset-cursor pagination: the btree `paginate` terminal and the ranked
//! (`search`/`vectorSearch`/`hybridSearch`) cursor pagination (ENH-030).

use super::*;

/// `paginate` terminal: keyset-cursor paging over the already-filtered,
/// already-sorted set. The sort columns mirror the producing sort (unbound
/// index fields after the eq prefix, then `_creationTime`, then `_id`); the
/// cursor encodes one value per column. Mirrors the ts/python engines'
/// `executePaginateTerminal` / `_execute_paginate_terminal`.
pub(super) fn execute_paginate_terminal(
    pag: &crate::query::Paginate,
    table_def: &TableDef,
    filtered: &[StoredRow],
    plan: &ScanPlan,
    dir: Order,
) -> Result<Value, RtDbError> {
    let mut sort_cols: Vec<SortCol> = Vec::new();
    if let Some(idx) = &plan.index_def {
        for field in idx.fields[plan.typed_eq.len()..].iter() {
            sort_cols.push(SortCol::Index(field.clone()));
        }
    }
    sort_cols.push(SortCol::CreatedAt);
    sort_cols.push(SortCol::Id);
    // Mirror the sort caller's per-column storage types so keyset
    // resume agrees with the ordering that produced `filtered`.
    let col_types: Vec<PgType> = sort_cols
        .iter()
        .map(|c| match c {
            SortCol::Index(field) => table_def
                .fields
                .get(field)
                .and_then(|ty| index_column_type(ty).ok())
                .map(|it| it.pg)
                .unwrap_or(PgType::Text),
            SortCol::CreatedAt => PgType::Number,
            SortCol::Id => PgType::Text,
        })
        .collect();
    paginate_result(pag, table_def, filtered, &sort_cols, &col_types, dir)
}

// ---------------------------------------------------------------------------
// Cursor-keyset pagination — a port of TS `paginateResult` and its helpers
// (`ts-client/src/in_memory.ts:1164-1290`). The cursor stores one value per
// sort column (unbound index fields, then `_creationTime`, then `_id`); the
// resume predicate is the standard OR-of-AND row-value comparison, so paging
// is stable — the unique `id` tiebreaker means no row is skipped or duplicated
// across pages.
// ---------------------------------------------------------------------------

/// A sort column for keyset pagination — either an indexed field or one of the
/// two synthetic tiebreakers. Mirrors the TS `sortKeys` sentinel strings
/// `__createdAt` / `__id` (`ts-client/src/in_memory.ts:1119-1120`) without
/// risking a collision with a real field name.
pub(super) enum SortCol {
    Index(String),
    CreatedAt,
    Id,
}

/// Cursor keyset pagination. `sorted` is already filtered (eq/range) and
/// sorted over `sort_cols` in direction `dir`. Returns a `Value` shaped as
/// `{docs, nextCursor?}` — the wire `Paginated<T>` (camelCase field names match
/// [`crate::query::Paginated`] and the TS `PaginatedResultJson`).
///
/// Fetch one past the page size so a next page is detectable without a second
/// pass; the extra is discarded after the has-next check (server `LIMIT n+1`).
/// The next cursor is built from the page's last row; absent when the page is
/// empty or this was the final page.
pub(super) fn paginate_result(
    paginate: &crate::query::Paginate,
    table_def: &TableDef,
    sorted: &[StoredRow],
    sort_cols: &[SortCol],
    col_types: &[PgType],
    dir: Order,
) -> Result<Value, RtDbError> {
    let num_items = std::cmp::min(paginate.num_items as usize, MAX_TAKE);

    // Decode + structurally validate the cursor (BAD_REQUEST on any failure —
    // the codec returns INTERNAL, so rewrap to match the live client's surface
    // and the TS `decodePaginateCursor` rethrow at `:1206-1217`).
    let cursor_values: Option<Vec<Value>> = match &paginate.cursor {
        None => None,
        Some(cursor) => {
            let decoded = crate::cursor::decode_cursor(cursor).map_err(|e| {
                RtDbError::new(
                    ErrorCode::BadRequest,
                    format!("invalid cursor: {}", e.message),
                )
            })?;
            if decoded.len() != sort_cols.len() {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    format!(
                        "cursor has {} value(s) but this query sorts over {} column(s)",
                        decoded.len(),
                        sort_cols.len()
                    ),
                ));
            }
            validate_cursor_values(&decoded, sort_cols, table_def)?;
            Some(decoded)
        }
    };

    // Apply the keyset resume predicate (strictly-after in the sort direction).
    let rows: Vec<&StoredRow> = match &cursor_values {
        Some(cv) => sorted
            .iter()
            .filter(|row| is_after_cursor(row, cv, sort_cols, col_types, dir))
            .collect(),
        None => sorted.iter().collect(),
    };

    let has_next = rows.len() > num_items;
    let page: Vec<&StoredRow> = rows.into_iter().take(num_items).collect();
    let docs: Vec<Value> = page.iter().map(|row| merge_doc(row)).collect();

    let next_cursor = match (has_next, page.last()) {
        (true, Some(last)) => {
            let keyset: Vec<Value> = sort_cols.iter().map(|c| sort_value(last, c)).collect();
            Some(crate::cursor::encode_cursor(&keyset)?)
        }
        _ => None,
    };

    let mut out = Map::new();
    out.insert("docs".to_string(), Value::Array(docs));
    if let Some(nc) = next_cursor {
        out.insert("nextCursor".to_string(), Value::String(nc));
    }
    Ok(Value::Object(out))
}

/// Type-checks decoded cursor values positionally against the sort columns —
/// a port of TS `validateCursorValues`
/// (`ts-client/src/in_memory.ts:1223-1244`). Index columns use
/// [`coerce_index_value`] (null is a legitimate optional-field value, so only
/// present values are type-checked); the final two columns are always
/// `_creationTime` (number) and `_id` (string).
pub(super) fn validate_cursor_values(
    cursor_values: &[Value],
    sort_cols: &[SortCol],
    table_def: &TableDef,
) -> Result<(), RtDbError> {
    for (i, col) in sort_cols.iter().enumerate() {
        let value = &cursor_values[i];
        match col {
            SortCol::Index(field) => {
                if !value.is_null() {
                    // Cursor values stay in the server's minted (stored) wire
                    // form: an int64 field's cursor component is a decimal
                    // STRING — the server's cursor decode rejects JSON
                    // numbers there even though its eq/filter paths now
                    // accept them (RT-002 loosened eq, not cursors), so this
                    // check is deliberately stricter than `coerce_index_value`.
                    let field_ty = table_def.fields.get(field);
                    let is_int64 = match field_ty {
                        Some(crate::schema::FieldType::Int64) => true,
                        Some(crate::schema::FieldType::Optional { inner }) => {
                            matches!(**inner, crate::schema::FieldType::Int64)
                        }
                        _ => false,
                    };
                    if is_int64 {
                        if value.as_str().and_then(|s| s.parse::<i64>().ok()).is_none() {
                            return Err(RtDbError::new(
                                ErrorCode::BadRequest,
                                "cursor value must be an int64 string",
                            ));
                        }
                    } else {
                        coerce_index_value(table_def, field, value)?;
                    }
                }
            }
            SortCol::CreatedAt => {
                if !value.is_number() {
                    return Err(RtDbError::new(
                        ErrorCode::BadRequest,
                        "cursor value for created_at must be a number",
                    ));
                }
            }
            SortCol::Id => {
                if !value.is_string() {
                    return Err(RtDbError::new(
                        ErrorCode::BadRequest,
                        "cursor value for id must be a string",
                    ));
                }
            }
        }
    }
    Ok(())
}

/// The keyset resume predicate: true when `row` sorts strictly after the cursor
/// row. This is the lexicographic "greater than" expanded to OR-of-AND —
///
///   (c0 OP v0) OR (c0 = v0 AND c1 OP v1) OR … —
///
/// where OP is `>` (asc) / `<` (desc). Evaluated with the same null-sorts-last
/// comparator as the sort, so it agrees with the ordering that produced
/// `sorted`. Ports `isAfterCursor` (`ts-client/src/in_memory.ts:1253-1276`).
///
/// `col_types` is the per-column storage type parallel to `sort_cols`, used to
/// select the comparison domain (int64 needs numeric parsing).
pub(super) fn is_after_cursor(
    row: &StoredRow,
    cursor_values: &[Value],
    sort_cols: &[SortCol],
    col_types: &[PgType],
    dir: Order,
) -> bool {
    let row_values: Vec<Value> = sort_cols.iter().map(|c| sort_value(row, c)).collect();
    keyset_is_after(&row_values, cursor_values, col_types, dir)
}

/// The resume predicate itself, over an already-extracted keyset. Factored out
/// of [`is_after_cursor`] so the ranked terminals (ENH-030), whose leading sort
/// column is a synthetic ranking key rather than a [`SortCol`], evaluate the
/// SAME predicate rather than a second copy of it.
pub(super) fn keyset_is_after(
    row_values: &[Value],
    cursor_values: &[Value],
    col_types: &[PgType],
    dir: Order,
) -> bool {
    for i in 0..row_values.len() {
        let mut prefix_equal = true;
        for j in 0..i {
            if compare_index_values(&row_values[j], &cursor_values[j], col_types[j])
                != std::cmp::Ordering::Equal
            {
                prefix_equal = false;
                break;
            }
        }
        if !prefix_equal {
            continue;
        }
        let cmp = compare_index_values(&row_values[i], &cursor_values[i], col_types[i]);
        let ahead = match dir {
            Order::Asc => cmp == std::cmp::Ordering::Greater,
            Order::Desc => cmp == std::cmp::Ordering::Less,
        };
        if ahead {
            return true;
        }
    }
    false
}

// ---------------------------------------------------------------------------
// ENH-030: cursor pagination over the ranked terminals. `paginate` composes
// with `search`/`vectorSearch`/`hybridSearch` as a PEER clause, the way `take`
// already composes with `search`: it does not change WHICH terminal runs, only
// the row cap, the resume predicate, and the envelope. The cursor codec and
// the resume predicate are the btree path's ([`crate::cursor`] +
// [`keyset_is_after`]); only the sort columns differ, and every one of them
// pages DESC, matching each ranked terminal's ORDER BY.
//
// Cursors are minted and consumed by this engine alone, so their shape need
// not match the server's — `vectorSearch` mints two values here where the
// server mints three, because this harness models no distance to page by.
// ---------------------------------------------------------------------------

/// One ranked candidate: the scalar ranking key (absent for `vectorSearch`),
/// the `_creationTime`/`_id` tie-breakers, and the merged doc.
pub(super) struct RankedRow {
    rank: Option<Value>,
    created_at: i64,
    id: String,
    doc: Value,
}

impl RankedRow {
    /// Lift a merged doc into a ranked candidate, reading the tie-breakers off
    /// its system fields. A doc reaching here always carries them
    /// ([`merge_doc`] layers them on at read time); the fallbacks keep the
    /// order total rather than panicking if one were ever absent.
    pub(super) fn new(rank: Option<Value>, doc: Value) -> Self {
        let created_at = doc
            .get("_creationTime")
            .and_then(Value::as_i64)
            .unwrap_or(i64::MIN);
        let id = doc
            .get("_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        Self {
            rank,
            created_at,
            id,
            doc,
        }
    }

    /// This row's keyset, parallel to the column types [`paginate_ranked`]
    /// derives from the same `has_rank` flag.
    fn keyset(&self, has_rank: bool) -> Vec<Value> {
        let mut out = Vec::with_capacity(3);
        if has_rank {
            out.push(self.rank.clone().unwrap_or(Value::Null));
        }
        out.push(Value::Number(serde_json::Number::from(self.created_at)));
        out.push(Value::String(self.id.clone()));
        out
    }
}

/// The cursor-encodable form of an `f64` ranking key. `Number::from_f64`
/// rejects NaN and infinity, which no ranking key can be — the trgm arm's
/// score is a finite ratio guarded against a zero-length field — so a miss is
/// an internal invariant break, not a caller error.
pub(super) fn rank_value(score: f64) -> Result<Value, RtDbError> {
    serde_json::Number::from_f64(score)
        .map(Value::Number)
        .ok_or_else(|| {
            RtDbError::new(
                ErrorCode::Internal,
                "search ranking key is not a finite number",
            )
        })
}

/// Sorts ranked candidates by rank desc, then `_creationTime` desc, then `_id`
/// desc — the total order every ranked terminal pages over, matching the
/// server's `ORDER BY <rank> DESC, created_at DESC, id DESC`. Rows with no
/// rank (`vectorSearch`) compare equal on that column and fall through to the
/// tie-breakers.
pub(super) fn sort_ranked_rows(rows: &mut [RankedRow]) {
    rows.sort_by(|a, b| {
        let null = Value::Null;
        let cmp = compare_index_values(
            a.rank.as_ref().unwrap_or(&null),
            b.rank.as_ref().unwrap_or(&null),
            PgType::Number,
        );
        if cmp != std::cmp::Ordering::Equal {
            return cmp.reverse();
        }
        b.created_at
            .cmp(&a.created_at)
            .then_with(|| b.id.cmp(&a.id))
    });
}

/// Keyset pagination over an already-ranked candidate list — the ranked
/// terminals' counterpart to [`paginate_result`], sharing its cursor codec,
/// its resume predicate, its `MAX_TAKE` page cap, and its probe-row has-next
/// detection. `rows` must already be in [`sort_ranked_rows`] order.
///
/// `has_rank` selects the keyset shape: `[rank, created_at, id]` for the
/// scored terminals, `[created_at, id]` for `vectorSearch`. Returns the wire
/// `Paginated` envelope (`{docs, nextCursor?}`) — never a bare array, which
/// would make `Paginated<T>` deserialization and the projection seam in
/// [`map_result_docs`] miss the docs.
pub(super) fn paginate_ranked(
    pag: &crate::query::Paginate,
    rows: Vec<RankedRow>,
    has_rank: bool,
) -> Result<Value, RtDbError> {
    let num_items = std::cmp::min(pag.num_items as usize, MAX_TAKE);
    let col_types: Vec<PgType> = if has_rank {
        vec![PgType::Number, PgType::Number, PgType::Text]
    } else {
        vec![PgType::Number, PgType::Text]
    };

    // Decode + structurally validate the cursor (BAD_REQUEST on any failure,
    // like the btree path — the codec itself returns INTERNAL).
    let cursor_values: Option<Vec<Value>> = match &pag.cursor {
        None => None,
        Some(cursor) => {
            let decoded = crate::cursor::decode_cursor(cursor).map_err(|e| {
                RtDbError::new(
                    ErrorCode::BadRequest,
                    format!("invalid cursor: {}", e.message),
                )
            })?;
            if decoded.len() != col_types.len() {
                return Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    format!(
                        "cursor has {} value(s) but this query sorts over {} column(s)",
                        decoded.len(),
                        col_types.len()
                    ),
                ));
            }
            validate_ranked_cursor_values(&decoded, has_rank)?;
            Some(decoded)
        }
    };

    // One row past the page is all it takes to know a next page exists; the
    // probe is dropped before the docs are built (server `LIMIT n+1`).
    let mut page: Vec<&RankedRow> = Vec::with_capacity(num_items + 1);
    for row in &rows {
        if let Some(cv) = &cursor_values
            && !keyset_is_after(&row.keyset(has_rank), cv, &col_types, Order::Desc)
        {
            continue;
        }
        page.push(row);
        if page.len() > num_items {
            break;
        }
    }
    let has_next = page.len() > num_items;
    page.truncate(num_items);

    let next_cursor = match (has_next, page.last()) {
        (true, Some(last)) => Some(crate::cursor::encode_cursor(&last.keyset(has_rank))?),
        _ => None,
    };
    let docs: Vec<Value> = page.into_iter().map(|row| row.doc.clone()).collect();

    let mut out = Map::new();
    out.insert("docs".to_string(), Value::Array(docs));
    if let Some(nc) = next_cursor {
        out.insert("nextCursor".to_string(), Value::String(nc));
    }
    Ok(Value::Object(out))
}

/// Type-checks a ranked terminal's decoded cursor positionally — the ranked
/// sort columns are synthetic rather than schema fields, so this is the
/// [`validate_cursor_values`] counterpart for them. The caller has already
/// checked the arity, so the indexing is in bounds.
pub(super) fn validate_ranked_cursor_values(
    values: &[Value],
    has_rank: bool,
) -> Result<(), RtDbError> {
    let tail = if has_rank {
        if !values[0].is_number() {
            return Err(RtDbError::new(
                ErrorCode::BadRequest,
                "cursor value for rank must be a number",
            ));
        }
        1
    } else {
        0
    };
    if !values[tail].is_number() {
        return Err(RtDbError::new(
            ErrorCode::BadRequest,
            "cursor value for created_at must be a number",
        ));
    }
    if !values[tail + 1].is_string() {
        return Err(RtDbError::new(
            ErrorCode::BadRequest,
            "cursor value for id must be a string",
        ));
    }
    Ok(())
}

/// Sort value for a column, normalizing an absent optional index field to
/// null. Ports TS `sortValue` (`ts-client/src/in_memory.ts:1281-1290`).
pub(super) fn sort_value(row: &StoredRow, col: &SortCol) -> Value {
    match col {
        SortCol::CreatedAt => Value::Number(serde_json::Number::from(row.created_at)),
        SortCol::Id => Value::String(row.id.clone()),
        SortCol::Index(field) => row.doc.get(field).cloned().unwrap_or(Value::Null),
    }
}
