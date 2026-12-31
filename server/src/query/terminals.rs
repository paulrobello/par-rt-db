//! Terminal compilers + the compile/execute routing for the btree-window
//! terminals (`get`/`count`/`distinct`/`aggregate`/`paginate`/`collect`/
//! `unique`/`first`) — ARC-203 mechanical split of the former `query.rs`.
//! SQL text is built here per terminal; typed binds are `EqBind`s so the
//! execute tails share one bind loop. Keep the compile path and the execute
//! path rejecting the same shapes for the same reasons (see `compile_query`).

use super::ReadConn;
use sqlx::PgPool;

use super::collect_filter_warnings;
use super::filter::compile_filter;
use super::row_auth::{
    authorize_predicate_body, owner_filter, row_auth_enforced_uid, row_auth_predicate_body,
};
use super::search::{
    CompileSearchCtx, SearchCtx, compile_hybrid_search, compile_search, compile_vector_search,
};
use super::{MAX_TAKE, check_query_combinations, validate_projection};
use std::collections::BTreeMap;

use crate::auth::{PrincipalCtx, authorize_table};
use crate::db::validate_db_name;
use crate::ddl::{pg_col, pg_schema, pg_table};
use crate::dsl::{
    AggregateGroup, AggregateGroupsTruncated, AggregateMultiGroup, AggregateOp, AggregateOpSqlExt,
    AggregateSpec, AggregateSpecOpsExt, EqBind, GroupBy, Order, Paginate, PaginatedResult, Query,
    QueryResult, eq_bind_for, eq_binds, filter_matches, row_visible_to,
};
use crate::error::RtDbError;
use crate::pagination::{decode_cursor, encode_cursor};
use crate::schema::{
    FieldType, IndexDef, SchemaDef, SchemaDefExt, TableDef, TableDefExt, indexed_column_type,
    parse_canonical_int64,
};

/// Result docs = stored doc merged with {"_id", "_creationTime", "_version"}.
/// get: point SELECT, null if missing. unique: error PreconditionFailed "unique query matched
/// multiple documents" if >1 row, null if 0. eq len may be a PREFIX of index fields (0..=all),
/// each typed like Task 5. Sort: unbound index fields in index order, then created_at, then id —
/// all in `order` direction. No index => eq must be empty, sort by (created_at, id).
/// `gt`/`gte`/`lt`/`lte` add an optional inequality bound on the single index field immediately
/// after the `eq` prefix (`index.fields[eq.len()]`): at most one of `gt`/`gte` and at most one of
/// `lt`/`lte` may be set, both may be set together for a bounded range, and the bound value is
/// typed via the same `eq_binds`/`eq_bind_for` conversion `txn.rs` uses for `eq`. A range bound
/// requires an index and a remaining (unconsumed by `eq`) index field -> BadRequest otherwise.
/// `first` is sugar over `take(1)`: applies the same eq/range/order filters with LIMIT 1 and
/// returns `Doc(Some)` (or `Doc(None)` if nothing matched) instead of `Docs`; mutually exclusive
/// with `take` and `unique`.
/// `count` is a terminal that runs `SELECT COUNT(*)` over the same eq/range WHERE clause as every
/// other terminal (no index required, same as collect), skipping ORDER BY/LIMIT entirely and
/// returning `Count(n)` uncapped by `MAX_TAKE`; mutually exclusive with `get`, `take`, `unique`,
/// `first`, and `order` (a count has no rows to order).
/// `distinct` is a terminal that runs `SELECT DISTINCT` over the index field immediately after the
/// `eq` prefix (`index.fields[eq.len()]`) using the same eq/range WHERE clause every other terminal
/// builds, returning `Distinct(values)` — a JSON array of those scalar values, ordered ascending
/// for deterministic output and capped by `MAX_TAKE`. Useful for autocomplete/facet UIs. Requires
/// both an `index` and an index field beyond the eq prefix → BadRequest otherwise. Mutually
/// exclusive with every other terminal except `eq`/range bounds/`filter` (which narrow the
/// matching set the distinct values are drawn from).
/// `aggregate` is a terminal that runs `SUM`/`AVG`/`MIN`/`MAX` over the index field immediately
/// after the `eq` prefix using the same eq/range WHERE clause, returning `Aggregate(value)` — a
/// bare scalar (null if no rows match). With `groupBy: true`, it groups by `index.fields[eq.len()]`
/// and aggregates `index.fields[eq.len()+1]`, returning `AggregateGroups([{key,value},…])`
/// ordered by group key and capped by `MAX_TAKE`. `sum`/`avg` require a numeric aggregate field
/// (`number` and `int64` both qualify — see `is_numeric_index_field`) → BadRequest otherwise.
/// `count` consumes no aggregate field at all. Requires an index AND
/// a field beyond the eq prefix (TWO fields beyond for `groupBy`) → BadRequest otherwise. Mutually
/// exclusive with every other terminal except `eq`/range bounds/`filter` (which narrow the
/// matching set); `take` is also rejected — group count is capped internally by `MAX_TAKE`.
/// Unknown table -> NotFound; unknown index / eq too long / get+query mix / unique+take /
/// first+take / first+unique / count+take / count+unique / count+first / count+order -> BadRequest.
/// `take: 0` is valid and returns an empty `Docs([])`, not an error.
/// `unique` without an `index` scans the whole table (LIMIT 2) and applies the same 0/1/>1 rule.
/// Compile a `Query` into a [`CompiledQuery`] — the SQL string and ordered
/// typed binds the server will execute — plus a list of compile-time warnings
/// (currently: filter on a declared-but-unindexed field). This is the single
/// compile chokepoint for the read path: `execute_query` calls it then binds +
/// fetches the result, and `POST /admin/db/{db}/explain` calls it to show the
/// operator exactly the SQL the server would run (the "no second compiler that
/// drifts" guarantee). Pure — takes the same args as `execute_query` MINUS the
/// `pool`, performs no I/O, and is not async.
///
/// Mirrors `execute_query`'s terminal routing exactly: validate_db_name +
/// authorize_table + table_def resolve → early returns for get/search/vector/
/// hybrid (their compile fns) → compile_query_window → terminal-specific compile
/// (count/distinct/aggregate/paginate/collect). The cascade-order invariants
/// (peer rejection, take cap, range-bound mutual exclusion) are re-checked here
/// so a request that would fail at execute time fails at compile time too — the
/// compile path and the execute path reject the same shapes for the same
/// reasons.
pub fn compile_query(
    db: &str,
    schema: &SchemaDef,
    q: &Query,
    ctx: &PrincipalCtx,
    include_deleted: bool,
) -> Result<(CompiledQuery, Vec<String>), RtDbError> {
    let warnings = collect_filter_warnings(schema, q);
    validate_db_name(db)?;
    authorize_table(ctx, &q.table)?;
    let owner = ctx.user_id.as_deref();
    let table_def = schema.table(&q.table)?;
    crate::auth::authorize_owner_scope_table(table_def, ctx)?;
    crate::auth::host_policy::schema_contract(ctx, &q.table, table_def)?;
    // Projection validation runs before every early return so all terminals
    // (including `get`) reject unknown field names at compile time — the same
    // shapes fail for the same reasons on the /explain path. Lookup validation
    // runs alongside it (unknown lookup table → NOT_FOUND, non-id field →
    // BAD_REQUEST, alias collisions, cap bound), and hands its aliases to the
    // projection gate so `fields` may name them.
    let lookup_aliases = super::lookup::validate_lookups(ctx, schema, table_def, q)?;
    if let Some(fields) = &q.fields {
        validate_projection(table_def, fields, &lookup_aliases)?;
    }
    let owner_field = table_def.owner_field.as_deref();
    let collaborators_field = table_def.collaborators_field.as_deref();
    let sctx = CompileSearchCtx {
        db,
        table_def,
        table_name: q.table.as_str(),
        owner_field,
        collaborators_field,
        ctx,
        include_deleted,
    };
    let _ = owner;

    // ENH-028 phase 2: one table-driven check replaces the old per-terminal
    // peer-rejection cascade (see `check_query_combinations` in `mod.rs`).
    // `gt`+`gte` and `lt`+`lte` mutual exclusion are rules in the same table
    // (`gt-excludes-gte`/`lt-excludes-lte`), so those no longer need a
    // separate inline check.
    check_query_combinations(q)?;
    if let Some(take) = q.take
        && take > MAX_TAKE
    {
        return Err(RtDbError::bad_request(format!(
            "take exceeds maximum of {MAX_TAKE}"
        )));
    }

    if let Some(id) = &q.get {
        return Ok((compile_point_read(&sctx, id)?, warnings));
    }

    // The ranked terminals take `paginate` as a peer parameter exactly the way
    // `search` already takes `take` (ENH-030): it does not change which
    // terminal runs — `cq.terminal` stays the terminal's own name — only the
    // row cap, the keyset resume predicate, and the result envelope.
    if let Some(vs) = &q.vector_search {
        return Ok((
            compile_vector_search(&sctx, vs, q.paginate.as_ref())?,
            warnings,
        ));
    }
    if let Some(hs) = &q.hybrid_search {
        return Ok((
            compile_hybrid_search(&sctx, hs, q.paginate.as_ref())?,
            warnings,
        ));
    }
    if let Some(search) = &q.search {
        return Ok((
            compile_search(&sctx, search, q.take, q.paginate.as_ref())?,
            warnings,
        ));
    }

    let w = compile_query_window(
        table_def,
        q,
        ctx,
        owner,
        owner_field,
        collaborators_field,
        include_deleted,
    )?;

    if q.count {
        return Ok((compile_count_terminal(w, db, &q.table)?, warnings));
    }
    if q.distinct {
        return Ok((
            compile_distinct_terminal(w, table_def, db, &q.table)?,
            warnings,
        ));
    }
    if let Some(agg) = &q.aggregate {
        return Ok((
            compile_aggregate_terminal(w, table_def, agg, db, &q.table)?,
            warnings,
        ));
    }

    let mut sort_cols: Vec<String> = match w.index_def {
        Some(idx) => idx.fields[w.eq_len..]
            .iter()
            .map(|field_name| format!("\"{}\"", pg_col(field_name)))
            .collect(),
        None => Vec::new(),
    };
    sort_cols.push("\"created_at\"".to_string());
    sort_cols.push("\"id\"".to_string());

    let dir = match q.order {
        Some(Order::Desc) => "DESC",
        _ => "ASC",
    };
    let order_by = sort_cols
        .iter()
        .map(|col| format!("{col} {dir}"))
        .collect::<Vec<_>>()
        .join(", ");

    if let Some(paginate) = &q.paginate {
        let sort = SortSpec {
            sort_cols,
            dir,
            order_by: &order_by,
        };
        let (cq, _ctx) = compile_paginate_terminal(w, table_def, paginate, sort, db, &q.table)?;
        return Ok((cq, warnings));
    }

    Ok((
        compile_collect_terminal(w, q, &order_by, db, &q.table)?,
        warnings,
    ))
}

/// A compiled read query: the SQL string (with `$n` placeholders) plus the
/// ordered typed binds to fill them, plus the wire terminal name for telemetry.
/// Produced by [`compile_query`] (and the per-terminal `compile_*_terminal`
/// helpers it dispatches to) and consumed by the matching `execute_*_terminal`
/// helper, which binds `binds` into a sqlx query in order and fetches. The
/// `/explain` admin route also consumes it — the SQL it shows the operator is
/// exactly the string this struct carries, never a second compiler's output.
///
/// `binds` is `Vec<EqBind>` rather than a broader enum because every value a
/// read path binds — eq/range binds, client filter binds, owner/collab uids,
/// `authorize` predicate binds, LIMIT/cursor values, and the search/vector
/// family's text queries, query vectors (as `[a,b,c]` text), and RRF `k` —
/// fits one of the four `EqBind` variants. Encoding them all uniformly is what
/// lets the execute tail be one shared bind loop per terminal.
#[derive(Debug, Clone)]
pub struct CompiledQuery {
    pub sql: String,
    pub binds: Vec<EqBind>,
    pub terminal: &'static str,
}

/// The compiled index window shared by every non-early-return terminal in
/// `execute_query`. Built once by `compile_query_window` and consumed by-value
/// on exactly one terminal's return path. The field set is precisely what the
/// inline terminals read — no speculative fields.
pub(crate) struct QueryWindow<'a> {
    pub(crate) index_def: Option<&'a IndexDef>,
    pub(crate) binds: Vec<EqBind>,
    pub(crate) eq_len: usize,
    pub(crate) range_binds: Vec<EqBind>,
    pub(crate) where_conditions: Vec<String>,
    pub(crate) filter_binds: Vec<EqBind>,
    pub(crate) limit_placeholder: usize,
}

/// Compiles the eq/range binds, the client `filter`, and the owner/collaborator/
/// `authorize` predicates into a `QueryWindow`. Verbatim lift of the block that
/// previously lived inline in `execute_query`; the locals it left behind
/// (`index_def`, `binds`, `eq_len`, `range_binds`, `where_conditions`,
/// `filter_binds`, `limit_placeholder`) became the returned struct's fields.
pub(crate) fn compile_query_window<'a>(
    table_def: &'a TableDef,
    q: &Query,
    ctx: &PrincipalCtx,
    owner: Option<&str>,
    owner_field: Option<&str>,
    collaborators_field: Option<&str>,
    include_deleted: bool,
) -> Result<QueryWindow<'a>, RtDbError> {
    let index_def: Option<&IndexDef> = match &q.index {
        Some(name) => {
            let index = table_def.index(name)?;
            // A vector index has no `f_` column to order or filter by.
            if index.vector.is_some() {
                return Err(RtDbError::bad_request(format!(
                    "index {name} is a vector index; use vectorSearch"
                )));
            }
            Some(index)
        }
        None => {
            if !q.eq.is_empty() {
                return Err(RtDbError::bad_request("eq requires an index"));
            }
            None
        }
    };

    let binds = match index_def {
        Some(idx) => eq_binds(table_def, idx, &q.eq)?,
        None => Vec::new(),
    };
    let eq_len = binds.len();

    let has_range_bound = q.gt.is_some() || q.gte.is_some() || q.lt.is_some() || q.lte.is_some();
    let range_field_name: Option<&str> = if has_range_bound {
        let idx =
            index_def.ok_or_else(|| RtDbError::bad_request("range bound requires an index"))?;
        if eq_len >= idx.fields.len() {
            return Err(RtDbError::bad_request(
                "range bound requires a remaining index field after eq",
            ));
        }
        Some(idx.fields[eq_len].as_str())
    } else {
        None
    };

    let mut range_where: Vec<String> = Vec::new();
    let mut range_binds: Vec<EqBind> = Vec::new();
    if let Some(field_name) = range_field_name {
        let field_type = table_def.fields.get(field_name).ok_or_else(|| {
            RtDbError::internal(format!("index references unknown field '{field_name}'"))
        })?;
        let col = pg_col(field_name);
        let lower =
            q.gt.as_ref()
                .map(|v| ("gt", ">", v))
                .or_else(|| q.gte.as_ref().map(|v| ("gte", ">=", v)));
        let upper =
            q.lt.as_ref()
                .map(|v| ("lt", "<", v))
                .or_else(|| q.lte.as_ref().map(|v| ("lte", "<=", v)));
        for (kind, op, value) in [lower, upper].into_iter().flatten() {
            let pos = eq_len + range_binds.len() + 1;
            let bind = eq_bind_for(field_type, value).map_err(|mut err| {
                if let Some(detail) = err.message.strip_prefix("eq value") {
                    err.message = format!("range bound '{kind}' on field '{field_name}'{detail}");
                }
                err
            })?;
            range_where.push(format!("\"{col}\" {op} ${pos}{}", bind.cast()));
            range_binds.push(bind);
        }
    }
    let mut where_conditions: Vec<String> = match index_def {
        Some(idx) => idx.fields[..eq_len]
            .iter()
            .enumerate()
            .zip(&binds)
            .map(|((i, field_name), bind)| {
                format!("\"{}\" = ${}{}", pg_col(field_name), i + 1, bind.cast())
            })
            .collect(),
        None => Vec::new(),
    };
    where_conditions.extend(range_where);

    // `filter` is an additional WHERE predicate composed after the eq/range
    // conditions. It binds after the eq+range binds, so the LIMIT and cursor
    // placeholder offsets below account for `filter_binds.len()`. When the
    // caller is an authenticated user and the table declares an `ownerField`
    // (and no `collaboratorsField`), `owner_filter` wraps the client filter
    // with a server-side equality predicate so the user sees only their own
    // rows; bypass callers (`None`) and tables without an `ownerField` get the
    // original filter back unchanged. When `collaboratorsField` is also
    // declared, the owner OR collaborator predicate is appended below as a
    // separate where_condition (FilterExpr has no jsonb-array membership leaf).
    let owner_only = owner_field.is_some() && collaborators_field.is_none();
    let effective_filter = if owner_only {
        owner_filter(q.filter.as_ref(), owner_field, owner)
    } else {
        q.filter.as_ref().cloned()
    };
    // Absolute 1-based position of the first client-filter bind; shared by the
    // client filter, the owner/collab uid bind, and the `authorize` predicate
    // fragment below. Each appends to `filter_binds`, so `start_pos +
    // binds.len()` (via `compile_filter_node` / `push_filter_bind`) keeps every
    // placeholder correctly numbered.
    let filter_start = eq_len + range_binds.len() + 1;
    let mut filter_binds: Vec<EqBind> = match &effective_filter {
        Some(filter) => {
            let (fragment, binds) = compile_filter(filter, table_def, filter_start, false)?;
            where_conditions.push(fragment);
            binds
        }
        None => Vec::new(),
    };
    // Owner OR collaborator predicate appended after the client filter. The
    // schema-validated identifiers are interpolated; the uid is `$n`-bound once
    // and reused on both sides of the OR. Same single-bind shape as owner-only.
    let row_auth_uid = row_auth_enforced_uid(owner_field, collaborators_field, owner);
    if let Some(uid) = row_auth_uid {
        let ph = filter_start + filter_binds.len();
        where_conditions.push(row_auth_predicate_body(
            owner_field,
            collaborators_field,
            ph,
        ));
        filter_binds.push(EqBind::Text(uid.to_string()));
    }
    // PA-008: owner-scoped token — the ownerField equality is its whole row
    // view (no collaborator arm; the table gate already refused ownerField-less
    // tables at compile time). The owner_filter wrap above is deliberately
    // untouched: the scope rides as its own predicate so the same fragment
    // shape applies on every terminal, wrapped or not.
    if let Some(scope) = ctx.owner_scope.as_deref() {
        let ph = filter_start + filter_binds.len();
        where_conditions.push(row_auth_predicate_body(owner_field, None, ph));
        filter_binds.push(EqBind::Text(scope.to_string()));
    }
    // `authorize` predicate (model C): when the table declares `authorize` and
    // the caller is a user, AND the resolved predicate into the scan. Composes
    // with owner/collab above (both must pass) — a table may declare both.
    // Bypass callers (`user_id = None`) and tables without `authorize` get no
    // fragment. Shares `filter_binds` so placeholders stay correctly numbered.
    if let Some(frag) = authorize_predicate_body(table_def, ctx, filter_start, &mut filter_binds)? {
        where_conditions.push(frag);
    }
    // FM-33 soft delete: a soft-delete table hides its stamped rows from every
    // read terminal unless the caller passed `include_deleted` (admin docs
    // pass-through only). The literal is bindless, so appending it here does
    // not shift `filter_start`-based placeholder numbering.
    if table_def.soft_delete && !include_deleted {
        where_conditions.push("\"deleted_at\" IS NULL".to_string());
    }
    if let Some(fragment) =
        crate::auth::host_policy::sql_visibility(&q.table, ctx, filter_start, &mut filter_binds)?
    {
        where_conditions.push(fragment);
    }
    let limit_placeholder = filter_start + filter_binds.len();

    Ok(QueryWindow {
        index_def,
        binds,
        eq_len,
        range_binds,
        where_conditions,
        filter_binds,
        limit_placeholder,
    })
}

/// `count` terminal SQL compilation: `SELECT COUNT(*)` over the compiled
/// window's WHERE clause. The compile half of the former inline `if q.count`
/// block — SQL and bind-order are byte-for-byte identical to the pre-refactor
/// cascade; only the sqlx bind+fetch tail lives in `execute_count_terminal`.
fn compile_count_terminal(
    w: QueryWindow<'_>,
    db: &str,
    table: &str,
) -> Result<CompiledQuery, RtDbError> {
    let QueryWindow {
        binds,
        range_binds,
        where_conditions,
        filter_binds,
        ..
    } = w;
    let pg_schema_name = pg_schema(db);
    let table_ident = pg_table(table);
    let mut sql = format!("SELECT COUNT(*) FROM \"{pg_schema_name}\".\"{table_ident}\"");
    if !where_conditions.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&where_conditions.join(" AND "));
    }
    let mut all = Vec::with_capacity(binds.len() + range_binds.len() + filter_binds.len());
    all.extend(binds);
    all.extend(range_binds);
    all.extend(filter_binds);
    Ok(CompiledQuery {
        sql,
        binds: all,
        terminal: "count",
    })
}

/// `count` terminal execute tail: bind `CompiledQuery.binds` into a scalar
/// `i64` query in order and fetch the count.
pub(crate) async fn execute_count_terminal(
    cq: CompiledQuery,
    pool: &PgPool,
) -> Result<QueryResult, RtDbError> {
    let CompiledQuery { sql, binds, .. } = cq;
    let mut query = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql));
    for bind in binds {
        query = match bind {
            EqBind::Text(v) => query.bind(v),
            EqBind::Num(v) => query.bind(v),
            EqBind::Bool(v) => query.bind(v),
            EqBind::I64(v) => query.bind(v),
        };
    }
    let mut conn = ReadConn::acquire(pool).await?;
    let fetched = query.fetch_one(&mut *conn).await;
    conn.finish();
    let count = fetched?;
    Ok(QueryResult::Count(count))
}

/// Distinct terminal SQL compilation: `SELECT DISTINCT` of the index field
/// immediately after the eq prefix over the same eq/range WHERE clause every
/// other terminal builds. The combination cascade already rejected every other
/// terminal; `distinct` composes only with `index`/`eq`/range bounds. The
/// preconditions below reject the no-index and no-remaining-field cases with
/// the same BadRequest shape as a missing-index `eq` bind. Capped by `MAX_TAKE`
/// for parity with `collect` (a distinct set bounded by the matching row count).
/// Compile half of the former inline `if q.distinct { … }` block — SQL and
/// bind-order byte-for-byte identical to the pre-refactor cascade.
fn compile_distinct_terminal(
    w: QueryWindow<'_>,
    table_def: &TableDef,
    db: &str,
    table: &str,
) -> Result<CompiledQuery, RtDbError> {
    let QueryWindow {
        index_def,
        binds,
        eq_len,
        range_binds,
        where_conditions,
        filter_binds,
        limit_placeholder,
    } = w;
    let idx = index_def.ok_or_else(|| {
        RtDbError::bad_request("distinct requires an index field beyond the eq prefix")
    })?;
    if eq_len >= idx.fields.len() {
        return Err(RtDbError::bad_request(
            "distinct requires an index field beyond the eq prefix",
        ));
    }
    let field_name = idx.fields[eq_len].as_str();
    // The field's existence is guaranteed by the schema's index definition
    // (validated at schema push), so no extra lookup is needed here.
    let col = pg_col(field_name);
    let pg_schema_name = pg_schema(db);
    let table_ident = pg_table(table);
    // Project the column to jsonb so a single `serde_json::Value` decoder
    // handles text/number/boolean columns uniformly. The physical column
    // name and schema/table identifiers are schema-validated and double-
    // quoted; only the LIMIT is `$n`-bound.
    // An int64 field projects through the same decimal-string wire
    // convention as aggregate sum/min/max (`OP(col)::text`): a raw jsonb
    // number loses precision past 2^53 in every JS/double client (RT-014).
    // It is ordered and capped on the column itself, so it sorts as a number.
    let field_is_int64 = table_def
        .fields
        .get(field_name)
        .is_some_and(is_int64_index_field);
    let projection = if field_is_int64 {
        format!("\"{col}\"")
    } else {
        format!("to_jsonb(\"{col}\")")
    };
    let mut sql =
        format!("SELECT DISTINCT {projection} AS v FROM \"{pg_schema_name}\".\"{table_ident}\"");
    if !where_conditions.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&where_conditions.join(" AND "));
    }
    sql.push_str(&format!(" ORDER BY v LIMIT ${limit_placeholder}"));
    if field_is_int64 {
        // `s.v`, because a bare `v` here would name the text output column.
        sql = format!("SELECT to_jsonb(s.v::text) AS v FROM ({sql}) s ORDER BY s.v");
    }
    let mut all = Vec::with_capacity(binds.len() + range_binds.len() + filter_binds.len() + 1);
    all.extend(binds);
    all.extend(range_binds);
    all.extend(filter_binds);
    all.push(EqBind::I64(i64::from(MAX_TAKE)));
    Ok(CompiledQuery {
        sql,
        binds: all,
        terminal: "distinct",
    })
}

/// Distinct terminal execute tail: bind + fetch, project rows to `Value`s.
pub(crate) async fn execute_distinct_terminal(
    cq: CompiledQuery,
    pool: &PgPool,
) -> Result<QueryResult, RtDbError> {
    let CompiledQuery { sql, binds, .. } = cq;
    // Rows missing an optional indexed field project to a SQL NULL cell
    // (`to_jsonb(NULL)` is SQL NULL), which sorts last under the ORDER BY
    // default — but sqlx cannot decode a NULL cell into `serde_json::Value`,
    // so decode as `Option` and surface those rows as JSON null.
    let mut query = sqlx::query_as::<_, (Option<serde_json::Value>,)>(sqlx::AssertSqlSafe(sql));
    for bind in binds {
        query = match bind {
            EqBind::Text(v) => query.bind(v),
            EqBind::Num(v) => query.bind(v),
            EqBind::Bool(v) => query.bind(v),
            EqBind::I64(v) => query.bind(v),
        };
    }
    let mut conn = ReadConn::acquire(pool).await?;
    let fetched = query.fetch_all(&mut *conn).await;
    conn.finish();
    let rows = fetched?;
    let values: Vec<serde_json::Value> = rows
        .into_iter()
        .map(|(v,)| v.unwrap_or(serde_json::Value::Null))
        .collect();
    Ok(QueryResult::Distinct(values))
}

/// Aggregate terminal SQL compilation. Routes by spec shape:
/// - single `op`, `groupBy: false` → scalar (`Aggregate`), legacy path;
/// - single `op`, `groupBy: true` → legacy grouped (`{key, value}` rows);
/// - `aggregates` map (and/or the wire-v2 `groupBy` field list) → the wire-v2
///   shapes (`AggregateMulti` object, `AggregateMultiGroups` `{keys, values}`
///   rows), all evaluated as ONE SQL query with N aggregate expressions in one
///   GROUP BY pass.
///
/// The combination cascade already rejected every other terminal; `aggregate`
/// composes only with `index`/`eq`/range bounds/`filter`. Group count is
/// capped by `MAX_TAKE` for parity with `collect`.
fn compile_aggregate_terminal(
    w: QueryWindow<'_>,
    table_def: &TableDef,
    agg: &AggregateSpec,
    db: &str,
    table: &str,
) -> Result<CompiledQuery, RtDbError> {
    let QueryWindow {
        index_def,
        binds,
        eq_len,
        range_binds,
        where_conditions,
        filter_binds,
        limit_placeholder,
    } = w;
    let ops = agg.aliased_ops()?;
    // Resolve the group fields. `count` aggregates rows, not a field — it
    // consumes no aggregate index field. Every other op needs an aggregate
    // field: the one after the eq prefix (plain), the one after the group
    // field (legacy groupBy), or — with an explicit groupBy list — the first
    // index field at or beyond the eq prefix NOT in the list.
    let group_fields: Vec<String> = match &agg.group_by {
        GroupBy::Bool(false) => Vec::new(),
        GroupBy::Bool(true) => {
            let idx = index_def.ok_or_else(|| {
                RtDbError::bad_request(
                    "aggregate groupBy requires an index field beyond the eq prefix",
                )
            })?;
            let group_field = idx.fields.get(eq_len).ok_or_else(|| {
                RtDbError::bad_request(
                    "aggregate groupBy requires an index field beyond the eq prefix",
                )
            })?;
            vec![group_field.clone()]
        }
        GroupBy::Fields(list) => {
            if list.is_empty() {
                return Err(RtDbError::bad_request(
                    "aggregate groupBy list must not be empty",
                ));
            }
            let idx = index_def.ok_or_else(|| {
                RtDbError::bad_request(
                    "aggregate groupBy requires an index field beyond the eq prefix",
                )
            })?;
            let mut seen = std::collections::BTreeSet::new();
            for field in list {
                let pos = idx.fields.iter().position(|f| f == field).ok_or_else(|| {
                    RtDbError::bad_request(format!(
                        "aggregate groupBy field '{field}' is not a declared index field"
                    ))
                })?;
                if pos < eq_len {
                    return Err(RtDbError::bad_request(format!(
                        "aggregate groupBy field '{field}' is inside the eq prefix"
                    )));
                }
                if !seen.insert(field.as_str()) {
                    return Err(RtDbError::bad_request(format!(
                        "aggregate groupBy field '{field}' is listed more than once"
                    )));
                }
            }
            list.clone()
        }
    };
    let needs_field = ops.iter().any(|(_, op)| op.needs_field());
    let agg_field_name: Option<String> = if !needs_field {
        None
    } else {
        let idx = index_def.ok_or_else(|| {
            RtDbError::bad_request("aggregate requires an index field beyond the eq prefix")
        })?;
        let agg_field = if agg.group_by == GroupBy::Bool(true) {
            idx.fields.get(eq_len + 1).ok_or_else(|| {
                RtDbError::bad_request(
                    "aggregate groupBy requires two index fields beyond the eq prefix",
                )
            })?
        } else {
            idx.fields
                .iter()
                .skip(eq_len)
                .find(|f| !group_fields.contains(f))
                .ok_or_else(|| {
                    RtDbError::bad_request(
                        "aggregate requires an index field beyond the eq prefix outside the groupBy list",
                    )
                })?
        };
        Some(agg_field.clone())
    };
    // Validate the aggregate field's schema type and sum/avg's numeric
    // requirement per op. count/min/max skip the numeric check.
    if let Some(name) = &agg_field_name {
        let agg_field_type = table_def.fields.get(name).ok_or_else(|| {
            RtDbError::internal(format!("index references unknown field '{name}'"))
        })?;
        for (alias, op) in &ops {
            if matches!(op, AggregateOp::Sum | AggregateOp::Avg)
                && !is_numeric_index_field(agg_field_type)
            {
                return Err(RtDbError::bad_request(format!(
                    "aggregate op {} requires a numeric index field",
                    if agg.op.is_some() {
                        op.sql_fn().to_lowercase()
                    } else {
                        alias.clone()
                    }
                )));
            }
        }
    }
    let pg_schema_name = pg_schema(db);
    let table_ident = pg_table(table);
    // int64 aggregate fields project sum/min/max through the field's own
    // decimal-string wire convention (`OP("col")::text`) — see
    // `is_int64_index_field` for why the bare JSON number was a defect.
    let agg_field_type = agg_field_name
        .as_deref()
        .and_then(|name| table_def.fields.get(name));
    let agg_field_is_int64 = agg_field_type.is_some_and(is_int64_index_field);
    let agg_field_is_bool = agg_field_type.is_some_and(is_boolean_index_field);
    // The aggregate expression per op: COUNT(*) for `count` (no column), else
    // OP("agg_col") over the resolved aggregate field.
    let expr_for = |op: AggregateOp| -> String {
        match (&agg_field_name, op) {
            (Some(name), _) if op.needs_field() => {
                let col = pg_col(name);
                if agg_field_is_bool {
                    match op {
                        AggregateOp::Min => return format!("BOOL_AND(\"{col}\")"),
                        AggregateOp::Max => return format!("BOOL_OR(\"{col}\")"),
                        _ => {}
                    }
                }
                let int64_text = if agg_field_is_int64
                    && matches!(op, AggregateOp::Sum | AggregateOp::Min | AggregateOp::Max)
                {
                    "::text"
                } else {
                    ""
                };
                format!("{}(\"{col}\"){int64_text}", op.sql_fn())
            }
            _ => "COUNT(*)".to_string(),
        }
    };
    let filter = FilterBinds {
        binds,
        range_binds,
        where_conditions,
        filter_binds,
    };
    let having = build_having(
        agg,
        &ops,
        &expr_for,
        agg_field_type,
        !group_fields.is_empty(),
        limit_placeholder,
    )?;
    let limit_placeholder = having.limit_placeholder;
    // Legacy routing: a single-`op` spec keeps the pre-v2 shapes byte-for-byte.
    if agg.op.is_some()
        && let GroupBy::Bool(grouped) = agg.group_by
    {
        if grouped {
            let Some(group_field) = group_fields.first() else {
                return Err(RtDbError::internal(
                    "aggregate groupBy resolved without a group field",
                ));
            };
            let group_col = AggregateGroupColumn::new(group_field, table_def);
            return compile_aggregate_grouped(
                group_col,
                expr_for(ops[0].1),
                filter,
                having,
                limit_placeholder,
                &pg_schema_name,
                &table_ident,
            );
        }
        return compile_aggregate_scalar(expr_for(ops[0].1), filter, &pg_schema_name, &table_ident);
    }
    // Wire-v2 routing: the `aggregates` map (with any groupBy form) and the
    // single-op + explicit-list combination.
    let values_json = {
        let mut parts = Vec::with_capacity(ops.len());
        for (alias, op) in &ops {
            parts.push(format!(
                "'{}', COALESCE(to_jsonb({}), 'null'::jsonb)",
                alias,
                expr_for(*op)
            ));
        }
        // A function takes at most 100 arguments, and each alias is two.
        let objects: Vec<String> = parts
            .chunks(50)
            .map(|chunk| format!("jsonb_build_object({})", chunk.join(", ")))
            .collect();
        format!("({})", objects.join(" || "))
    };
    if group_fields.is_empty() {
        return compile_aggregate_multi(values_json, filter, &pg_schema_name, &table_ident);
    }
    compile_aggregate_multi_groups(
        group_fields
            .iter()
            .map(|f| AggregateGroupColumn::new(f, table_def))
            .collect(),
        values_json,
        filter,
        having,
        limit_placeholder,
        &pg_schema_name,
        &table_ident,
    )
}

/// Wire-v2 ungrouped multi-op SQL compilation: one row, one jsonb object
/// `{"alias": value, …}` decoded into `AggregateMulti`. SQL aggregates without
/// GROUP BY always yield exactly one row.
fn compile_aggregate_multi(
    values_json: String,
    filter: FilterBinds,
    pg_schema_name: &str,
    table_ident: &str,
) -> Result<CompiledQuery, RtDbError> {
    let FilterBinds {
        binds,
        range_binds,
        where_conditions,
        filter_binds,
    } = filter;
    let mut sql =
        format!("SELECT to_jsonb({values_json}) AS v FROM \"{pg_schema_name}\".\"{table_ident}\"");
    if !where_conditions.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&where_conditions.join(" AND "));
    }
    let mut all = Vec::with_capacity(binds.len() + range_binds.len() + filter_binds.len());
    all.extend(binds);
    all.extend(range_binds);
    all.extend(filter_binds);
    Ok(CompiledQuery {
        sql,
        binds: all,
        terminal: "aggregate_multi",
    })
}

/// One group-by column: its double-quoted identifier plus whether the
/// declared field type is int64. An int64 group column projects its key
/// through `to_jsonb(col::text)` — the decimal-string wire convention every
/// other int64 projection follows — because the bare `to_jsonb(col)` jsonb
/// number loses precision past 2^53 in every f64-parsing client (RT-105).
/// The ORDER BY expression stays the raw jsonb projection so group keys keep
/// ascending numerically with the NULL group last, exactly as before.
struct AggregateGroupColumn {
    ident: String,
    int64: bool,
}

impl AggregateGroupColumn {
    fn new(field: &str, table: &TableDef) -> Self {
        Self {
            ident: format!("\"{}\"", pg_col(field)),
            int64: table.fields.get(field).is_some_and(is_int64_index_field),
        }
    }

    fn projection(&self) -> String {
        let cast = if self.int64 { "::text" } else { "" };
        format!("to_jsonb({}{cast})", self.ident)
    }

    fn order(&self) -> String {
        // Int64 keys retain numeric ordering before their wire projection.
        format!("to_jsonb({})", self.ident)
    }
}

/// Wire-v2 grouped SQL compilation: each row is one jsonb array
/// `[k1, …, kn, {alias: value, …}]` — the flat-array wrapper lets a single
/// `(serde_json::Value,)` decoder serve any group arity (sqlx cannot decode a
/// variably-arity row into a static tuple). Group keys pass through
/// `to_jsonb` so a NULL group surfaces as JSON null inside the array (an
/// int64 key column projects through `::text`, RT-105); the values object
/// COALESCEs each aggregate to `'null'::jsonb` like the scalar path.
/// `ORDER BY` restates the raw key columns (jsonb ordering matches the
/// legacy grouped path, NULLS LAST default).
fn compile_aggregate_multi_groups(
    group_cols: Vec<AggregateGroupColumn>,
    values_json: String,
    filter: FilterBinds,
    having: HavingSql,
    limit_placeholder: usize,
    pg_schema_name: &str,
    table_ident: &str,
) -> Result<CompiledQuery, RtDbError> {
    let FilterBinds {
        binds,
        range_binds,
        where_conditions,
        filter_binds,
    } = filter;
    let mut row_parts: Vec<String> = group_cols
        .iter()
        .map(AggregateGroupColumn::projection)
        .collect();
    row_parts.push(format!("to_jsonb({values_json})"));
    let mut sql = format!(
        "SELECT to_jsonb(jsonb_build_array({})) AS row FROM \"{pg_schema_name}\".\"{table_ident}\"",
        row_parts.join(", ")
    );
    if !where_conditions.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&where_conditions.join(" AND "));
    }
    let order = group_cols
        .iter()
        .map(AggregateGroupColumn::order)
        .collect::<Vec<_>>()
        .join(", ");
    sql.push_str(&format!(
        " GROUP BY {group_list}{having} ORDER BY {order} LIMIT ${limit_placeholder}",
        group_list = group_cols
            .iter()
            .map(|c| c.ident.as_str())
            .collect::<Vec<_>>()
            .join(", "),
        having = having.clause,
    ));
    let mut all = Vec::with_capacity(binds.len() + range_binds.len() + filter_binds.len() + 2);
    all.extend(binds);
    all.extend(range_binds);
    all.extend(filter_binds);
    all.extend(having.binds);
    // One past the cap: an extra row is how execution detects truncation.
    all.push(EqBind::I64(i64::from(MAX_TAKE) + 1));
    Ok(CompiledQuery {
        sql,
        binds: all,
        terminal: "aggregate_multi_groups",
    })
}

/// The compiled `HAVING` clause (empty when the spec has none), its binds, and
/// the LIMIT placeholder number that follows them.
struct HavingSql {
    clause: String,
    binds: Vec<EqBind>,
    limit_placeholder: usize,
}

/// Compile `agg.having` into `" HAVING CAST(expr AS double precision) op $n …"`.
/// Names resolve against the evaluated `(alias, op)` pairs. The cast compares
/// int64 `sum`/`min`/`max` numerically rather than through their `::text`
/// wire projection. A NULL aggregate fails every bound, like SQL.
fn build_having(
    agg: &AggregateSpec,
    ops: &[(String, AggregateOp)],
    expr_for: &dyn Fn(AggregateOp) -> String,
    agg_field_type: Option<&FieldType>,
    grouped: bool,
    first_placeholder: usize,
) -> Result<HavingSql, RtDbError> {
    let mut out = HavingSql {
        clause: String::new(),
        binds: Vec::new(),
        limit_placeholder: first_placeholder,
    };
    let Some(having) = &agg.having else {
        return Ok(out);
    };
    if !grouped {
        return Err(RtDbError::bad_request("aggregate having requires groupBy"));
    }
    if having.is_empty() {
        return Err(RtDbError::bad_request("aggregate having must not be empty"));
    }
    let mut conds = Vec::new();
    for (name, cmp) in having {
        let Some((_, op)) = ops.iter().find(|(alias, _)| alias == name) else {
            return Err(RtDbError::bad_request(format!(
                "aggregate having references unknown aggregate '{name}'"
            )));
        };
        let bounds = cmp.bounds();
        if bounds.is_empty() {
            return Err(RtDbError::bad_request(format!(
                "aggregate having '{name}' needs at least one bound"
            )));
        }
        if !matches!(op, AggregateOp::Count) && !agg_field_type.is_some_and(is_numeric_index_field)
        {
            return Err(RtDbError::bad_request(format!(
                "aggregate having '{name}' requires a numeric aggregate"
            )));
        }
        for (sql_op, bound) in bounds {
            out.binds.push(EqBind::Num(bound));
            conds.push(format!(
                "CAST({} AS double precision) {sql_op} ${}",
                expr_for(*op),
                first_placeholder + out.binds.len() - 1
            ));
        }
    }
    out.clause = format!(" HAVING {}", conds.join(" AND "));
    out.limit_placeholder = first_placeholder + out.binds.len();
    Ok(out)
}

/// The eq/range/filter binds and their WHERE clause, carved out of
/// `QueryWindow` (dropping `index_def`/`eq_len`, which the aggregate
/// terminals resolve before compiling). Shared by `compile_aggregate_grouped`
/// and `compile_aggregate_scalar` so each stays under clippy's
/// argument-count threshold.
struct FilterBinds {
    binds: Vec<EqBind>,
    range_binds: Vec<EqBind>,
    where_conditions: Vec<String>,
    filter_binds: Vec<EqBind>,
}

/// Grouped aggregate SQL compilation:
/// `SELECT to_jsonb(group_col), COALESCE(to_jsonb(OP(agg_col)), 'null'::jsonb) … GROUP BY … ORDER BY <key expr> LIMIT $`.
/// The value COALESCE mirrors the scalar branch: a group whose aggregate
/// input is entirely NULL aggregates to SQL NULL, which must surface as JSON
/// null, not fail the decoder. The key is NOT COALESCEd — jsonb `'null'`
/// sorts before every other scalar, so COALESCEing it would flip the NULLS
/// LAST order `ORDER BY <key expr>` gives the SQL NULL group. An int64 group
/// column's key projects through `::text` (RT-105) while its ORDER BY keeps
/// the raw jsonb projection, so the ascending numeric order is unchanged.
fn compile_aggregate_grouped(
    group_col: AggregateGroupColumn,
    agg_expr: String,
    filter: FilterBinds,
    having: HavingSql,
    limit_placeholder: usize,
    pg_schema_name: &str,
    table_ident: &str,
) -> Result<CompiledQuery, RtDbError> {
    let FilterBinds {
        binds,
        range_binds,
        where_conditions,
        filter_binds,
    } = filter;
    let mut sql = format!(
        "SELECT {} AS k, COALESCE(to_jsonb({agg_expr}), 'null'::jsonb) AS v FROM \"{pg_schema_name}\".\"{table_ident}\"",
        group_col.projection(),
    );
    if !where_conditions.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&where_conditions.join(" AND "));
    }
    let order_expr = group_col.order();
    sql.push_str(&format!(
        " GROUP BY {col}{having} ORDER BY {order} LIMIT ${limit_placeholder}",
        col = group_col.ident,
        having = having.clause,
        order = order_expr,
    ));
    let mut all = Vec::with_capacity(binds.len() + range_binds.len() + filter_binds.len() + 2);
    all.extend(binds);
    all.extend(range_binds);
    all.extend(filter_binds);
    all.extend(having.binds);
    // One past the cap: an extra row is how execution detects truncation.
    all.push(EqBind::I64(i64::from(MAX_TAKE) + 1));
    Ok(CompiledQuery {
        sql,
        binds: all,
        terminal: "aggregate",
    })
}

/// Scalar (ungrouped) aggregate SQL compilation:
/// `SELECT COALESCE(to_jsonb(OP(agg_col)), 'null'::jsonb) …`.
/// Verbatim lift of the former scalar branch's SQL builder.
fn compile_aggregate_scalar(
    agg_expr: String,
    filter: FilterBinds,
    pg_schema_name: &str,
    table_ident: &str,
) -> Result<CompiledQuery, RtDbError> {
    let FilterBinds {
        binds,
        range_binds,
        where_conditions,
        filter_binds,
    } = filter;
    let mut sql = format!(
        "SELECT COALESCE(to_jsonb({agg_expr}), 'null'::jsonb) AS v FROM \"{pg_schema_name}\".\"{table_ident}\""
    );
    if !where_conditions.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&where_conditions.join(" AND "));
    }
    let mut all = Vec::with_capacity(binds.len() + range_binds.len() + filter_binds.len());
    all.extend(binds);
    all.extend(range_binds);
    all.extend(filter_binds);
    Ok(CompiledQuery {
        sql,
        binds: all,
        terminal: "aggregate",
    })
}

/// Aggregate terminal execute tail: branch on the `terminal` tag, bind, and
/// fetch. The legacy `aggregate` tag covers both the scalar and the grouped
/// `{key, value}` shape — the compiled SQL itself encodes which (its SELECT
/// list), so that path dispatches on the SQL's projection. The wire-v2 tags
/// (`aggregate_multi` / `aggregate_multi_groups`) each have their own shape.
pub(crate) async fn execute_aggregate_terminal(
    cq: CompiledQuery,
    pool: &PgPool,
) -> Result<QueryResult, RtDbError> {
    let CompiledQuery {
        sql,
        binds,
        terminal,
    } = cq;
    match terminal {
        // Rows missing the group field form one SQL NULL group, which sorts
        // last under `ORDER BY k`'s NULLS LAST default — but sqlx cannot
        // decode a NULL cell into `serde_json::Value`, so decode the key as
        // `Option` and surface that group's key as JSON null (the value is
        // COALESCEd in the SQL; see compile_aggregate_grouped).
        "aggregate" if sql.contains("GROUP BY") => {
            let mut query = sqlx::query_as::<_, (Option<serde_json::Value>, serde_json::Value)>(
                sqlx::AssertSqlSafe(sql),
            );
            for bind in binds {
                query = match bind {
                    EqBind::Text(v) => query.bind(v),
                    EqBind::Num(v) => query.bind(v),
                    EqBind::Bool(v) => query.bind(v),
                    EqBind::I64(v) => query.bind(v),
                };
            }
            let mut conn = ReadConn::acquire(pool).await?;
            let fetched = query.fetch_all(&mut *conn).await;
            conn.finish();
            let mut rows = fetched?;
            let truncated = rows.len() > MAX_TAKE as usize;
            rows.truncate(MAX_TAKE as usize);
            let groups: Vec<AggregateGroup> = rows
                .into_iter()
                .map(|(k, v)| AggregateGroup {
                    key: k.unwrap_or(serde_json::Value::Null),
                    value: v,
                })
                .collect();
            Ok(if truncated {
                QueryResult::AggregateGroupsTruncated(AggregateGroupsTruncated {
                    groups,
                    truncated: true,
                })
            } else {
                QueryResult::AggregateGroups(groups)
            })
        }
        "aggregate" => {
            let _ = terminal; // shape encoded by SQL; tag unused on this path
            let mut query = sqlx::query_as::<_, (serde_json::Value,)>(sqlx::AssertSqlSafe(sql));
            for bind in binds {
                query = match bind {
                    EqBind::Text(v) => query.bind(v),
                    EqBind::Num(v) => query.bind(v),
                    EqBind::Bool(v) => query.bind(v),
                    EqBind::I64(v) => query.bind(v),
                };
            }
            let mut conn = ReadConn::acquire(pool).await?;
            let fetched = query.fetch_one(&mut *conn).await;
            conn.finish();
            let (v,) = fetched?;
            Ok(QueryResult::Aggregate(v))
        }
        "aggregate_multi" => {
            let mut query = sqlx::query_as::<_, (serde_json::Value,)>(sqlx::AssertSqlSafe(sql));
            for bind in binds {
                query = match bind {
                    EqBind::Text(v) => query.bind(v),
                    EqBind::Num(v) => query.bind(v),
                    EqBind::Bool(v) => query.bind(v),
                    EqBind::I64(v) => query.bind(v),
                };
            }
            let mut conn = ReadConn::acquire(pool).await?;
            let fetched = query.fetch_one(&mut *conn).await;
            conn.finish();
            let (v,) = fetched?;
            Ok(QueryResult::AggregateMulti(v))
        }
        // Each row is one jsonb array `[k1, …, kn, {alias: value, …}]` (see
        // compile_aggregate_multi_groups); split off the trailing values
        // object. A NULL group decodes as JSON null inside the array, so no
        // Option decoding is needed.
        "aggregate_multi_groups" => {
            let mut query = sqlx::query_as::<_, (serde_json::Value,)>(sqlx::AssertSqlSafe(sql));
            for bind in binds {
                query = match bind {
                    EqBind::Text(v) => query.bind(v),
                    EqBind::Num(v) => query.bind(v),
                    EqBind::Bool(v) => query.bind(v),
                    EqBind::I64(v) => query.bind(v),
                };
            }
            let mut conn = ReadConn::acquire(pool).await?;
            let fetched = query.fetch_all(&mut *conn).await;
            conn.finish();
            let mut rows = fetched?;
            let truncated = rows.len() > MAX_TAKE as usize;
            rows.truncate(MAX_TAKE as usize);
            let mut groups = Vec::with_capacity(rows.len());
            for (row,) in rows {
                let mut parts = match row {
                    serde_json::Value::Array(parts) => parts,
                    other => {
                        return Err(RtDbError::internal(format!(
                            "aggregate_multi_groups row is not an array: {other:?}"
                        )));
                    }
                };
                let values = parts
                    .pop()
                    .ok_or_else(|| RtDbError::internal("aggregate_multi_groups row is empty"))?;
                let values: BTreeMap<String, serde_json::Value> = serde_json::from_value(values)
                    .map_err(|e| {
                        RtDbError::internal(format!(
                            "aggregate_multi_groups values are not an object: {e}"
                        ))
                    })?;
                groups.push(AggregateMultiGroup {
                    keys: parts,
                    values,
                });
            }
            Ok(if truncated {
                QueryResult::AggregateMultiGroupsTruncated(AggregateGroupsTruncated {
                    groups,
                    truncated: true,
                })
            } else {
                QueryResult::AggregateMultiGroups(groups)
            })
        }
        other => Err(RtDbError::internal(format!(
            "unknown aggregate terminal tag '{other}'"
        ))),
    }
}

/// The sort spec for a paginated scan, computed once by the caller from the
/// query window's index fields: `sort_cols` (the unbound index fields +
/// `created_at` + `id`), `dir` (`ASC`/`DESC`), and `order_by` (the joined
/// `"col" DIR, …` clause). Bundled so `compile_paginate_terminal` stays under
/// clippy's argument-count threshold.
struct SortSpec<'a> {
    sort_cols: Vec<String>,
    dir: &'a str,
    order_by: &'a str,
}

/// Paginate terminal SQL compilation: keyset-paginated scan over the compiled
/// window's WHERE clause, using `sort` (see [`SortSpec`]). Fetches one extra
/// row to detect a next page; the cursor encodes the last row's sort-column
/// values. Compile half of the former inline `if let Some(paginate) =
/// &q.paginate { … }` block — SQL and bind-order byte-for-byte identical to
/// the pre-refactor cascade. The `index_def` + `eq_len` are returned alongside
/// the [`CompiledQuery`] so the executor can build the next-page cursor from
/// the last row's projected fields.
fn compile_paginate_terminal<'a>(
    w: QueryWindow<'a>,
    table_def: &TableDef,
    paginate: &Paginate,
    sort: SortSpec<'_>,
    db: &str,
    table: &str,
) -> Result<(CompiledQuery, PaginateExecCtx<'a>), RtDbError> {
    let SortSpec {
        sort_cols,
        dir,
        order_by,
    } = sort;
    let QueryWindow {
        index_def,
        binds,
        eq_len,
        range_binds,
        mut where_conditions,
        filter_binds,
        ..
    } = w;
    let num_items = paginate.num_items.min(MAX_TAKE);

    // Sort-column types parallel `sort_cols`, for cursor bind typing.
    let sort_col_types: Vec<SortCol> = {
        let mut v: Vec<SortCol> = match index_def {
            Some(idx) => idx.fields[eq_len..]
                .iter()
                .map(|fname| {
                    let ft = table_def.fields.get(fname).ok_or_else(|| {
                        RtDbError::internal(format!("index references unknown field '{fname}'"))
                    })?;
                    Ok(SortCol::IndexField(ft))
                })
                .collect::<Result<Vec<_>, RtDbError>>()?,
            None => Vec::new(),
        };
        v.push(SortCol::CreatedAt);
        v.push(SortCol::Id);
        v
    };

    // Decode the cursor (if any) and append the keyset resume predicate to
    // the eq/range WHERE already built for this query.
    let cursor_start = eq_len + range_binds.len() + filter_binds.len() + 1;
    let cursor_binds: Vec<EqBind> = if let Some(cursor) = &paginate.cursor {
        let cursor_values = decode_cursor(cursor)?;
        if cursor_values.len() != sort_cols.len() {
            return Err(RtDbError::bad_request(format!(
                "cursor has {} value(s) but this query sorts over {} column(s)",
                cursor_values.len(),
                sort_cols.len()
            )));
        }
        // The btree scan sorts every column the same way, so the per-column
        // `dirs` slice is that one direction repeated.
        let dirs = vec![dir; sort_cols.len()];
        let (clause, binds) = build_cursor_conditions(
            &cursor_values,
            &sort_cols,
            &sort_col_types,
            &dirs,
            cursor_start,
        )?;
        where_conditions.push(clause);
        binds
    } else {
        Vec::new()
    };

    let limit_placeholder = cursor_start + cursor_binds.len();
    let pg_schema_name = pg_schema(db);
    let table_ident = pg_table(table);
    let mut sql = format!(
        "SELECT \"id\", \"doc\", \"created_at\", \"version\" FROM \"{pg_schema_name}\".\"{table_ident}\""
    );
    if !where_conditions.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&where_conditions.join(" AND "));
    }
    sql.push_str(" ORDER BY ");
    sql.push_str(order_by);
    sql.push_str(&format!(" LIMIT ${limit_placeholder}"));

    let mut all = Vec::with_capacity(
        binds.len() + range_binds.len() + filter_binds.len() + cursor_binds.len() + 1,
    );
    all.extend(binds);
    all.extend(range_binds);
    all.extend(filter_binds);
    all.extend(cursor_binds);
    // Fetch one extra row so a next page can be detected without a second
    // round-trip; the extra is discarded after the has-next check.
    all.push(EqBind::I64(i64::from(num_items) + 1));

    let cq = CompiledQuery {
        sql,
        binds: all,
        terminal: "paginate",
    };
    Ok((
        cq,
        PaginateExecCtx {
            index_def,
            eq_len,
            num_items,
        },
    ))
}

/// Postgres-fetch context the paginate executor needs to build the next-page
/// cursor after the rows come back. Pure metadata — no SQL of its own.
pub(crate) struct PaginateExecCtx<'a> {
    pub(crate) index_def: Option<&'a IndexDef>,
    pub(crate) eq_len: usize,
    pub(crate) num_items: u32,
}

/// Paginate terminal execute tail: bind + fetch, then build the next-page
/// cursor from the last row's sort-column values.
pub(crate) async fn execute_paginate_terminal(
    cq: CompiledQuery,
    ctx: PaginateExecCtx<'_>,
    pool: &PgPool,
) -> Result<QueryResult, RtDbError> {
    let CompiledQuery { sql, binds, .. } = cq;
    let PaginateExecCtx {
        index_def,
        eq_len,
        num_items,
    } = ctx;
    let mut query =
        sqlx::query_as::<_, (String, serde_json::Value, i64, i64)>(sqlx::AssertSqlSafe(sql));
    for bind in binds {
        query = match bind {
            EqBind::Text(v) => query.bind(v),
            EqBind::Num(v) => query.bind(v),
            EqBind::Bool(v) => query.bind(v),
            EqBind::I64(v) => query.bind(v),
        };
    }
    let mut conn = ReadConn::acquire(pool).await?;
    let fetched = query.fetch_all(&mut *conn).await;
    conn.finish();
    let mut rows = fetched?;

    let has_next = rows.len() > num_items as usize;
    if has_next {
        rows.pop();
    }

    // The next cursor is built from the last row of the page (after the
    // extra is discarded); absent when the page is empty or last.
    let next_cursor = if has_next && let Some((last_id, last_doc, last_created_at, _)) = rows.last()
    {
        let mut cursor_values: Vec<serde_json::Value> = Vec::new();
        if let Some(idx) = index_def {
            for fname in &idx.fields[eq_len..] {
                // RT-003: an optional indexed field can be absent — the stored
                // absence is the NULL sort group, and the cursor carries it as
                // JSON null (the same encoding `decode_cursor` hands back).
                // Minting an internal error here made every DESC page over
                // such an index fail with a 500 whose body leaked an internal
                // message.
                cursor_values.push(
                    last_doc
                        .get(fname)
                        .cloned()
                        .unwrap_or(serde_json::Value::Null),
                );
            }
        }
        cursor_values.push(serde_json::json!(*last_created_at));
        cursor_values.push(serde_json::Value::String(last_id.clone()));
        Some(encode_cursor(&cursor_values)?)
    } else {
        None
    };

    let docs = rows
        .into_iter()
        .map(|(id, doc, created_at, version)| merge_doc(id, doc, created_at, version))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(QueryResult::Paginated(PaginatedResult {
        docs,
        next_cursor,
    }))
}

/// `unique`/`first`/`collect` fall-through terminal SQL compilation: scans the
/// compiled window's WHERE clause ordered by `order_by`, applies a `limit`
/// derived from `unique` (2), `first` (1), or `take` (defaulting to `MAX_TAKE`),
/// and shapes the result (`Doc`/`Doc(None)` for unique/first, `Docs` for
/// collect). Unprojected queries keep the former SQL and bind order byte-for-
/// byte; projected queries select only the validated user keys in SQL.
fn compile_collect_terminal(
    w: QueryWindow<'_>,
    q: &Query,
    order_by: &str,
    db: &str,
    table: &str,
) -> Result<CompiledQuery, RtDbError> {
    let QueryWindow {
        binds,
        range_binds,
        where_conditions,
        filter_binds,
        limit_placeholder,
        ..
    } = w;
    let limit: u32 = if q.unique {
        2
    } else if q.first {
        1
    } else {
        q.take.unwrap_or(MAX_TAKE)
    };

    let pg_schema_name = pg_schema(db);
    let table_ident = pg_table(table);
    let (doc_select, projection_binds) = match q.fields.as_deref() {
        None => ("\"doc\"".to_string(), Vec::new()),
        Some(fields) => {
            // Lookup source fields ride the SQL projection too: expansion runs
            // on the terminal output BEFORE the in-process project_result pass,
            // so it still needs the id/id-array inputs; the post-projection
            // pass then strips them (aliases are attached by expansion, not
            // present at SQL time).
            let projection_fields = fields
                .iter()
                .filter(|field| !field.starts_with('_'))
                .chain(q.lookups.iter().map(|lk| &lk.field))
                .collect::<std::collections::BTreeSet<_>>();
            if projection_fields.is_empty() {
                ("'{}'::jsonb".to_string(), Vec::new())
            } else {
                let placeholders = projection_fields
                    .iter()
                    .enumerate()
                    .map(|(index, _)| format!("${}::text", limit_placeholder + index + 1))
                    .collect::<Vec<_>>()
                    .join(", ");
                let sql = format!(
                    "(\"doc\" - ARRAY(SELECT key FROM jsonb_object_keys(\"doc\") AS keys(key) WHERE key <> ALL(ARRAY[{placeholders}])))"
                );
                let binds = projection_fields
                    .into_iter()
                    .map(|field| EqBind::Text(field.clone()))
                    .collect::<Vec<_>>();
                (sql, binds)
            }
        }
    };
    let mut sql = format!(
        "SELECT \"id\", {doc_select}, \"created_at\", \"version\" FROM \"{pg_schema_name}\".\"{table_ident}\""
    );
    if !where_conditions.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&where_conditions.join(" AND "));
    }
    sql.push_str(" ORDER BY ");
    sql.push_str(order_by);
    sql.push_str(&format!(" LIMIT ${limit_placeholder}"));

    let mut all = Vec::with_capacity(
        binds.len() + range_binds.len() + filter_binds.len() + 1 + projection_binds.len(),
    );
    all.extend(binds);
    all.extend(range_binds);
    all.extend(filter_binds);
    all.push(EqBind::I64(i64::from(limit)));
    all.extend(projection_binds);
    // The wire terminal name distinguishes the three shapes (unique/first/
    // collect) for the executor's result-shaping switch and for /explain.
    let terminal: &'static str = if q.unique {
        "unique"
    } else if q.first {
        "first"
    } else {
        "collect"
    };
    Ok(CompiledQuery {
        sql,
        binds: all,
        terminal,
    })
}

/// `unique`/`first`/`collect` terminal execute tail: bind + fetch, then shape
/// per the wire `terminal` tag (`unique`/`first` → `Doc`, `collect` → `Docs`).
pub(crate) async fn execute_collect_terminal(
    cq: CompiledQuery,
    pool: &PgPool,
) -> Result<QueryResult, RtDbError> {
    let CompiledQuery {
        sql,
        binds,
        terminal,
    } = cq;
    let mut query =
        sqlx::query_as::<_, (String, serde_json::Value, i64, i64)>(sqlx::AssertSqlSafe(sql));
    for bind in binds {
        query = match bind {
            EqBind::Text(v) => query.bind(v),
            EqBind::Num(v) => query.bind(v),
            EqBind::Bool(v) => query.bind(v),
            EqBind::I64(v) => query.bind(v),
        };
    }
    let mut conn = ReadConn::acquire(pool).await?;
    let fetched = query.fetch_all(&mut *conn).await;
    conn.finish();
    let mut rows = fetched?;

    if terminal == "unique" {
        if rows.len() > 1 {
            return Err(RtDbError::precondition(
                "unique query matched multiple documents",
            ));
        }
        return match rows.pop() {
            Some((id, doc, created_at, version)) => Ok(QueryResult::Doc(Some(merge_doc(
                id, doc, created_at, version,
            )?))),
            None => Ok(QueryResult::Doc(None)),
        };
    }

    if terminal == "first" {
        return match rows.pop() {
            Some((id, doc, created_at, version)) => Ok(QueryResult::Doc(Some(merge_doc(
                id, doc, created_at, version,
            )?))),
            None => Ok(QueryResult::Doc(None)),
        };
    }

    let docs = rows
        .into_iter()
        .map(|(id, doc, created_at, version)| merge_doc(id, doc, created_at, version))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(QueryResult::Docs(docs))
}

/// A sort column's nature, used to type cursor binds. For the btree terminals
/// the sort order is always the unbound index fields (those after the `eq`
/// prefix) followed by `created_at` then `id`; the ranked terminals
/// (`search`/`vectorSearch`/`hybridSearch`) sort by a [`SortCol::Rank`] key
/// followed by the same two tie-breakers.
pub(crate) enum SortCol<'a> {
    /// An unbound indexed user field — typed via its declared `FieldType`, so
    /// cursor binds reuse the same `eq_bind_for` path as `eq` prefixes.
    IndexField(&'a FieldType),
    /// `created_at` column — stored as `bigint`. The cursor value is bound as
    /// float8 and cast to bigint in the SQL (`$n::bigint`) so the comparison
    /// is integer-vs-integer regardless of the float8 wire type.
    CreatedAt,
    /// `id` column — stored as `text`.
    Id,
    /// A ranked terminal's ranking key: `search`'s `ts_rank`/`similarity`
    /// (Postgres `real`), `vectorSearch`'s metric distance, or
    /// `hybridSearch`'s RRF fused score (both `double precision`). The cursor
    /// value is bound as float8 and the placeholder carries an explicit
    /// `::float8` cast, so the comparison is float8-vs-float8 for the two
    /// double-precision keys and a lossless float4→float8 promotion for
    /// `ts_rank` (the minted cursor value is that same promotion, so the
    /// resume boundary is exact). ENH-030.
    Rank,
}

impl SortCol<'_> {
    /// Returns the SQL placeholder (with cast when needed) and the typed bind
    /// for one cursor value at 1-based position `pos`.
    fn cursor_bind(
        &self,
        value: &serde_json::Value,
        pos: usize,
    ) -> Result<(String, EqBind), RtDbError> {
        match self {
            SortCol::IndexField(ft) => {
                // RT-165: the server mints int64 cursor values as canonical
                // decimal strings, so a JSON number in an int64 slot is a
                // garbage cursor, not a coercion candidate — a number past
                // 2^53 loses exactness through the f64 wire type and would
                // silently resume at the wrong page. The eq/range paths keep
                // their own RT-002 coercion; only the cursor kind is strict.
                let (pg_type, _) = indexed_column_type(ft)?;
                if pg_type == "bigint" {
                    let s = value.as_str().ok_or_else(|| {
                        RtDbError::bad_request(
                            "cursor value for an int64 column must be a decimal string",
                        )
                    })?;
                    let n = parse_canonical_int64(s).ok_or_else(|| {
                        RtDbError::bad_request(
                            "cursor value for an int64 column must be a decimal string",
                        )
                    })?;
                    return Ok((format!("${pos}::bigint"), EqBind::I64(n)));
                }
                let bind = eq_bind_for(ft, value)?;
                Ok((format!("${pos}{}", bind.cast()), bind))
            }
            SortCol::CreatedAt => {
                let n = value.as_f64().ok_or_else(|| {
                    RtDbError::bad_request("cursor value for created_at must be a number")
                })?;
                Ok((format!("${pos}::bigint"), EqBind::Num(n)))
            }
            SortCol::Id => {
                let s = value.as_str().ok_or_else(|| {
                    RtDbError::bad_request("cursor value for id must be a string")
                })?;
                Ok((format!("${pos}"), EqBind::Text(s.to_string())))
            }
            SortCol::Rank => {
                // JSON has no non-finite numbers, so a NaN or infinite
                // distance travels as one of these three strings.
                let non_finite = match value.as_str() {
                    Some("NaN") => Some(f64::NAN),
                    Some("Infinity") => Some(f64::INFINITY),
                    Some("-Infinity") => Some(f64::NEG_INFINITY),
                    _ => None,
                };
                let n = value.as_f64().or(non_finite).ok_or_else(|| {
                    RtDbError::bad_request("cursor value for the ranking key must be a number")
                })?;
                Ok((format!("${pos}::float8"), EqBind::Num(n)))
            }
        }
    }
}

/// Builds the keyset-pagination resume predicate for a cursor over `sort_cols`
/// with per-column directions `dirs` (`"ASC"`/`"DESC"`, one entry per sort
/// column). Per-column rather than one shared direction because
/// `vectorSearch` sorts nearest-distance-first (`ASC`) but keeps the
/// `created_at`/`id` tie-breakers `DESC` like every other ranked terminal
/// (ENH-030); the btree `paginate` terminal passes the same direction for
/// every column. The cursor stores one value per sort column, in order; the
/// predicate is the standard row-value comparison expanded to OR-of-AND:
///
/// ```text
/// (c0 OP v0)
///   OR (c0 = v0 AND c1 OP v1)
///   OR ...
///   OR (c0 = v0 AND ... AND cN-1 = vN-1 AND cN OP vN)
/// ```
///
/// where OP is `>` (ASC) or `<` (DESC) for that column. Because `id` is always
/// the final sort column and is globally unique, this fully determines a
/// stable order — no row is skipped or duplicated across pages. `dirs` carries
/// one direction per sort column rather than one shared direction because
/// `vectorSearch` sorts nearest-distance-first (`ASC`) while keeping the
/// `created_at`/`id` tie-breakers `DESC` like every other ranked terminal
/// (ENH-030); the btree `paginate` terminal passes the same direction for
/// every column. `next_bind_idx` is the 1-based position of the first new
/// bind. Returns the fully parenthesized predicate and the binds in
/// placeholder order.
pub(crate) fn build_cursor_conditions(
    cursor_values: &[serde_json::Value],
    sort_cols: &[String],
    sort_col_types: &[SortCol<'_>],
    dirs: &[&str],
    next_bind_idx: usize,
) -> Result<(String, Vec<EqBind>), RtDbError> {
    let mut binds: Vec<EqBind> = Vec::new();
    let mut branches: Vec<String> = Vec::new();
    for i in 0..sort_cols.len() {
        let mut conjuncts: Vec<String> = Vec::new();
        for j in 0..=i {
            if cursor_values[j].is_null() && matches!(sort_col_types[j], SortCol::IndexField(_)) {
                // A null cursor value carries a NULL sort group: Postgres
                // `= NULL` never matches, so the null-aware conjuncts mirror
                // the engines' null-safe comparator (null sorts last in asc /
                // first in desc). Prefix equality binds nothing and compares
                // group membership; an asc boundary ends the walk (nothing
                // sorts after NULLS LAST); a desc boundary reaches every
                // non-null row. Bindless — placeholder numbering of later
                // conjuncts shifts down naturally with `binds.len()`. The
                // tiebreakers (created_at/id) stay kind-strict on nulls — no
                // doc ever carries a null there, so a null in those slots is
                // a garbage cursor.
                conjuncts.push(if j < i {
                    format!("{} IS NULL", sort_cols[j])
                } else if dirs[j] == "DESC" {
                    format!("({} IS NOT NULL)", sort_cols[j])
                } else {
                    "FALSE".to_string()
                });
                continue;
            }
            let pos = next_bind_idx + binds.len();
            let (placeholder, bind) = sort_col_types[j].cursor_bind(&cursor_values[j], pos)?;
            let cmp = if j < i {
                "="
            } else if dirs[j] == "DESC" {
                "<"
            } else {
                ">"
            };
            let cmp_sql = format!("{} {cmp} {placeholder}", sort_cols[j]);
            // RT-003: under ASC NULLS LAST the NULL sort group sits AFTER
            // every non-null value, and `col > $v` never matches a stored
            // NULL (`NULL > v` is NULL) — without the explicit IS NULL arm,
            // paginating past a non-null boundary silently dropped every
            // null/absent row. DESC needs no arm: the NULL group sorts
            // FIRST there, i.e. before any non-null cursor value, so strict
            // `<` already excludes it (and a null cursor value takes the
            // bindless null-group path above).
            if j == i && dirs[j] == "ASC" && matches!(sort_col_types[j], SortCol::IndexField(_)) {
                conjuncts.push(format!("({cmp_sql} OR {} IS NULL)", sort_cols[j]));
            } else {
                conjuncts.push(cmp_sql);
            }
            binds.push(bind);
        }
        branches.push(conjuncts.join(" AND "));
    }
    Ok((format!("({})", branches.join(" OR ")), binds))
}

/// `get` (point read) terminal SQL compilation. Compile half of the former
/// inline `point_read` body — SQL byte-for-byte identical to the pre-refactor
/// cascade. The id bind is encoded as `EqBind::Text` so the executor uses the
/// same bind loop every other terminal does. Per-row owner/collaborator and
/// `authorize` filtering happen post-fetch in the executor (silent filter —
/// Convex-like), so neither appears in the SQL.
fn compile_point_read(sctx: &CompileSearchCtx<'_>, id: &str) -> Result<CompiledQuery, RtDbError> {
    let db = sctx.db;
    let table_name = sctx.table_name;
    let pg_schema_name = pg_schema(db);
    let table_ident = pg_table(table_name);
    // FM-33: a soft-delete table's point read hides stamped rows the same way
    // the scan terminals do — a deleted doc reads as absent unless the admin
    // `includeDeleted` pass-through is set. Bindless literal appended to `$1`.
    let soft_filter = if sctx.table_def.soft_delete && !sctx.include_deleted {
        " AND \"deleted_at\" IS NULL"
    } else {
        ""
    };
    let mut binds = vec![EqBind::Text(id.to_string())];
    let host_filter =
        crate::auth::host_policy::sql_visibility(table_name, sctx.ctx, 1, &mut binds)?
            .map(|fragment| format!(" AND {fragment}"))
            .unwrap_or_default();
    let sql = format!(
        "SELECT \"id\", \"doc\", \"created_at\", \"version\" FROM \"{pg_schema_name}\".\"{table_ident}\" WHERE \"id\" = $1{soft_filter}{host_filter}"
    );
    Ok(CompiledQuery {
        sql,
        binds,
        terminal: "get",
    })
}

pub(crate) async fn point_read(
    sctx: &SearchCtx<'_>,
    cq: CompiledQuery,
    owner: Option<&str>,
) -> Result<QueryResult, RtDbError> {
    let pool = sctx.pool;
    let table_def = sctx.table_def;
    let owner_field = sctx.owner_field;
    let collaborators_field = sctx.collaborators_field;
    let ctx = sctx.ctx;
    let CompiledQuery { sql, binds, .. } = cq;
    let mut query =
        sqlx::query_as::<_, (String, serde_json::Value, i64, i64)>(sqlx::AssertSqlSafe(sql));
    for bind in binds {
        query = match bind {
            EqBind::Text(v) => query.bind(v),
            EqBind::Num(v) => query.bind(v),
            EqBind::Bool(v) => query.bind(v),
            EqBind::I64(v) => query.bind(v),
        };
    }
    let row: Option<(String, serde_json::Value, i64, i64)> = query.fetch_optional(pool).await?;

    match row {
        Some((id, doc, created_at, version)) => {
            // Per-row: a user may only point-read a doc they own OR appear in
            // the collaborators array of. Silent filter (Convex-like) — docs
            // neither owned-by nor shared-with the caller read as absent.
            if let Some(uid) = row_auth_enforced_uid(owner_field, collaborators_field, owner)
                && !row_visible_to(&doc, owner_field, collaborators_field, uid)
            {
                return Ok(QueryResult::Doc(None));
            }
            // PA-008: the scoped token's point-read twin — a doc whose
            // ownerField value is not the scope reads as absent.
            if let Some(scope) = ctx.owner_scope.as_deref()
                && table_def
                    .owner_field
                    .as_deref()
                    .and_then(|f| doc.get(f))
                    .and_then(|v| v.as_str())
                    != Some(scope)
            {
                return Ok(QueryResult::Doc(None));
            }
            // `authorize` predicate gate (user-only; bypass callers and
            // owner/collab-only tables are unaffected). Composes with the
            // owner/collab check above — both must pass when a table declares
            // both. Silent on a false predicate (Doc(None)), matching the
            // Convex-style point-read filtering above.
            if let Some(expr) = &table_def.authorize
                && ctx.user_id.is_some()
                && !filter_matches(&doc, expr, ctx, table_def)
            {
                return Ok(QueryResult::Doc(None));
            }
            Ok(QueryResult::Doc(Some(merge_doc(
                id, doc, created_at, version,
            )?)))
        }
        None => Ok(QueryResult::Doc(None)),
    }
}

/// Whether an indexed field's declared type is numeric enough for `sum`/`avg`.
/// `Number` and `Int64` both qualify (`Optional<…>` unwraps one layer).
fn is_numeric_index_field(ty: &FieldType) -> bool {
    match ty {
        FieldType::Number | FieldType::Int64 => true,
        FieldType::Optional { inner } => is_numeric_index_field(inner),
        _ => false,
    }
}

fn is_boolean_index_field(ty: &FieldType) -> bool {
    match ty {
        FieldType::Boolean => true,
        FieldType::Optional { inner } => is_boolean_index_field(inner),
        _ => false,
    }
}

/// Whether `sum`/`min`/`max` over this field project through the int64
/// decimal-string wire convention. Postgres returns exact `numeric`/`bigint`
/// for these; casting the aggregate expression to `text` keeps those exact
/// digits in the JSON — the same convention the field's own reads and writes
/// already follow (a JSON number is IEEE-754 to every JS consumer, so the
/// bare `to_jsonb` projection was silently wrong past 2^53). `avg` is
/// excluded on purpose: a fractional mean has no int64 representation and
/// stays a JSON number (documented in FEATURE_MATRIX row 13). `count` never
/// takes a field.
fn is_int64_index_field(ty: &FieldType) -> bool {
    match ty {
        FieldType::Int64 => true,
        FieldType::Optional { inner } => is_int64_index_field(inner),
        _ => false,
    }
}

/// Merges a stored doc with its system fields. Result docs never collide on
/// these keys: `validate_doc` rejects any `"_"`-prefixed field at write time.
pub(crate) fn merge_doc(
    id: String,
    doc: serde_json::Value,
    created_at: i64,
    version: i64,
) -> Result<serde_json::Value, RtDbError> {
    let mut map = match doc {
        serde_json::Value::Object(map) => map,
        _ => return Err(RtDbError::internal("stored doc is not a JSON object")),
    };
    map.insert("_id".to_string(), serde_json::Value::String(id));
    map.insert("_creationTime".to_string(), serde_json::json!(created_at));
    map.insert("_version".to_string(), serde_json::json!(version));
    Ok(serde_json::Value::Object(map))
}

#[cfg(test)]
mod cursor_null_tests {
    use super::*;

    fn cols(vty: &FieldType) -> (Vec<String>, Vec<SortCol<'_>>) {
        (
            vec![
                "\"v\"".to_string(),
                "\"created_at\"".to_string(),
                "\"id\"".to_string(),
            ],
            vec![SortCol::IndexField(vty), SortCol::CreatedAt, SortCol::Id],
        )
    }

    #[test]
    fn null_boundary_asc_ends_the_walk() {
        let vty = FieldType::Optional {
            inner: Box::new(FieldType::Number),
        };
        let (cols, types) = cols(&vty);
        let (sql, binds) = build_cursor_conditions(
            &[
                serde_json::json!(null),
                serde_json::json!(0),
                serde_json::json!(""),
            ],
            &cols,
            &types,
            &["ASC", "ASC", "ASC"],
            1,
        )
        .unwrap();
        assert_eq!(
            sql,
            "(FALSE OR \"v\" IS NULL AND \"created_at\" > $1::bigint OR \"v\" IS NULL AND \"created_at\" = $2::bigint AND \"id\" > $3)"
        );
        assert_eq!(binds.len(), 3);
    }

    #[test]
    fn null_boundary_desc_reaches_non_null_rows() {
        let vty = FieldType::Optional {
            inner: Box::new(FieldType::Number),
        };
        let (cols, types) = cols(&vty);
        let (sql, binds) = build_cursor_conditions(
            &[
                serde_json::json!(null),
                serde_json::json!(0),
                serde_json::json!(""),
            ],
            &cols,
            &types,
            &["DESC", "DESC", "DESC"],
            1,
        )
        .unwrap();
        assert_eq!(
            sql,
            "((\"v\" IS NOT NULL) OR \"v\" IS NULL AND \"created_at\" < $1::bigint OR \"v\" IS NULL AND \"created_at\" = $2::bigint AND \"id\" < $3)"
        );
        assert_eq!(binds.len(), 3);
    }

    #[test]
    fn null_prefix_uses_is_null_and_keeps_numbering() {
        let vty = FieldType::Optional {
            inner: Box::new(FieldType::Number),
        };
        let (cols, types) = cols(&vty);
        // v null (prefix), boundary on created_at: the IS NULL conjunct binds
        // nothing, so created_at takes $1, not $2.
        let (sql, binds) = build_cursor_conditions(
            &[
                serde_json::json!(null),
                serde_json::json!(1700000000000i64),
                serde_json::json!("m"),
            ],
            &cols,
            &types,
            &["DESC", "DESC", "DESC"],
            1,
        )
        .unwrap();
        assert_eq!(
            sql,
            "((\"v\" IS NOT NULL) OR \"v\" IS NULL AND \"created_at\" < $1::bigint OR \"v\" IS NULL AND \"created_at\" = $2::bigint AND \"id\" < $3)"
        );
        assert_eq!(binds.len(), 3);
    }
}
