//! Pure wire/DSL vocabulary shared by the read and write paths: the
//! serde-derived request/response types clients put on the wire (`Query`,
//! `FilterExpr`, `Transaction`, `Step`, the search/aggregate terminal specs),
//! the typed bind helpers (`EqBind`/`eq_binds`/`eq_bind_for`) both executors
//! share, and the pure in-memory predicate evaluators (`filter_matches`,
//! `row_visible_to`). This module has NO sqlx/tokio dependency by design —
//! `query.rs` (read executor) and `txn.rs` (write executor) both build on it,
//! so neither imports the other's types (ARC-202: this extraction broke the
//! former `query.rs` <-> `txn.rs` type cycle; both re-export what they used to
//! own so existing `crate::query::` / `crate::txn::` paths keep resolving).
//!
//! The types here are the server's implementation of the four-way wire
//! contract (`server/src/protocol.rs`, `ts-client/src/protocol.ts`,
//! `rust-client/src/wire.rs`, `python-client/src/par_rt_db/wire.py`): every
//! serde tag, field name, and casing is load-bearing and deliberately
//! non-uniform — do not normalize them.

use std::cmp::Ordering;

use crate::auth::PrincipalCtx;
use crate::error::RtDbError;
use crate::schema::{FieldType, IndexDef, TableDef, indexed_column_type};
pub use par_rt_db_core::wire::FilterExpr;

// ARC-007: the wire `Query` and its terminal/helper types are now defined once
// in `par_rt_db_core::query` (same reasoning as `FilterExpr`/`Step` before it:
// two Rust copies of one wire type can only drift). Re-exported here at their
// historical path so every `crate::dsl::` call site keeps resolving.
// Server-only behavior lives in the extension traits below — the orphan rule
// forbids inherent impls on these foreign types.
pub use par_rt_db_core::query::{
    AggregateGroup, AggregateGroupsTruncated, AggregateMultiGroup, AggregateOp, AggregateSpec,
    GroupBy, HavingCmp, HybridSearchQuery, Order, Paginate, Query, SearchMode, SearchQuery,
    SearchRankMode, VectorSearchQuery,
};

/// Server-side extension methods on the core [`Query`] (orphan rule: an
/// inherent `impl` on the foreign `par_rt_db_core::query::Query` is not
/// allowed). Bring this trait into scope alongside `Query` for the
/// `.terminal_name()` call syntax.
pub trait QueryTerminalNameExt {
    /// The wire label for this query's terminal — the output mode an operator
    /// sees in the subscription inspector (`GET /admin/subscriptions`).
    /// Terminals are mutually exclusive (validated in `execute_query`), so the
    /// first set field wins; a query with no terminal is a plain `collect`.
    fn terminal_name(&self) -> &'static str;
}

impl QueryTerminalNameExt for Query {
    fn terminal_name(&self) -> &'static str {
        if self.get.is_some() {
            "get"
        } else if self.count {
            "count"
        } else if self.distinct {
            "distinct"
        } else if self.aggregate.is_some() {
            "aggregate"
        } else if self.search.is_some() {
            "search"
        } else if self.vector_search.is_some() {
            "vectorSearch"
        } else if self.hybrid_search.is_some() {
            "hybridSearch"
        } else if self.paginate.is_some() {
            "paginate"
        } else if self.first {
            "first"
        } else if self.unique {
            "unique"
        } else if self.take.is_some() {
            "take"
        } else {
            "collect"
        }
    }
}

/// Server-side extension methods on the core [`AggregateOp`] (orphan rule —
/// see [`QueryTerminalNameExt`]).
pub trait AggregateOpSqlExt {
    /// The SQL aggregate function name (uppercase, matching the SQL keyword).
    fn sql_fn(self) -> &'static str;
    /// Whether this op aggregates a field value (and so needs an aggregate
    /// index field beyond the eq prefix / group field). `Count` counts rows and
    /// consumes no field.
    fn needs_field(self) -> bool;
}

impl AggregateOpSqlExt for AggregateOp {
    fn sql_fn(self) -> &'static str {
        match self {
            AggregateOp::Sum => "SUM",
            AggregateOp::Avg => "AVG",
            AggregateOp::Min => "MIN",
            AggregateOp::Max => "MAX",
            AggregateOp::Count => "COUNT",
        }
    }

    fn needs_field(self) -> bool {
        !matches!(self, AggregateOp::Count)
    }
}

/// Server-side extension methods on the core [`AggregateSpec`] (orphan rule —
/// see [`QueryTerminalNameExt`]).
pub trait AggregateSpecOpsExt {
    /// The ops to evaluate as `(alias, op)` pairs in deterministic order. A
    /// single-`op` spec aliases its result by the lowercase op name (used only
    /// by the wire-v2 result shapes). Enforces exactly-one-of and the alias
    /// charset — aliases become `jsonb_build_object` labels, so anything
    /// outside `[A-Za-z0-9_]` (≤ 64 chars) is rejected rather than escaped.
    fn aliased_ops(&self) -> Result<Vec<(String, AggregateOp)>, RtDbError>;
}

impl AggregateSpecOpsExt for AggregateSpec {
    fn aliased_ops(&self) -> Result<Vec<(String, AggregateOp)>, RtDbError> {
        match (&self.op, &self.aggregates) {
            (Some(op), None) => Ok(vec![(op.sql_fn().to_lowercase(), *op)]),
            (None, Some(map)) => {
                if map.is_empty() {
                    return Err(RtDbError::bad_request("aggregates must not be empty"));
                }
                for alias in map.keys() {
                    if alias.is_empty() || alias.len() > 64 {
                        return Err(RtDbError::bad_request(
                            "aggregates alias must be 1-64 characters",
                        ));
                    }
                    if !alias.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                        return Err(RtDbError::bad_request(
                            "aggregates alias may contain only [A-Za-z0-9_]",
                        ));
                    }
                }
                Ok(map.iter().map(|(a, o)| (a.clone(), *o)).collect())
            }
            (Some(_), Some(_)) => Err(RtDbError::bad_request(
                "aggregate op and aggregates are mutually exclusive",
            )),
            (None, None) => Err(RtDbError::bad_request(
                "aggregate requires op or aggregates",
            )),
        }
    }
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(untagged)]
pub enum QueryResult {
    Doc(Option<serde_json::Value>),       // get / unique: doc or null
    Docs(Vec<serde_json::Value>),         // take / collect
    Count(i64),                           // count: total matching rows, uncapped by MAX_TAKE
    Paginated(PaginatedResult),           // paginate: page of docs + optional next cursor
    Distinct(Vec<serde_json::Value>), // distinct: unique values of index.fields[eq.len()] over the matching set
    Aggregate(serde_json::Value), // aggregate: bare scalar (null if no rows match), e.g. `42`, `"x"`, `null`
    AggregateGroups(Vec<AggregateGroup>), // aggregate groupBy: array of `{key, value}` rows
    /// Wire v2 `aggregates` map, ungrouped: one object alias → value, e.g.
    /// `{"revenue": 1250.5, "orders": 42}`. A NULL aggregate surfaces as JSON
    /// null per alias.
    AggregateMulti(serde_json::Value),
    /// Wire v2 multi-op / multi-field groupBy rows: `keys` are the group's
    /// values of the groupBy fields in declared order; `values` maps each
    /// alias (or, for a single-`op` spec, the lowercase op name) to its
    /// aggregate. Ordered by group keys ascending, capped by `MAX_TAKE`.
    AggregateMultiGroups(Vec<AggregateMultiGroup>),
    /// A legacy grouped aggregate that hit the `MAX_TAKE` group cap:
    /// `{groups, truncated: true}`. Under the cap the bare array is returned.
    AggregateGroupsTruncated(AggregateGroupsTruncated<AggregateGroup>),
    /// The wire-v2 grouped analogue of [`QueryResult::AggregateGroupsTruncated`].
    AggregateMultiGroupsTruncated(AggregateGroupsTruncated<AggregateMultiGroup>),
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PaginatedResult {
    pub docs: Vec<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// `Step`/`Transaction` are now `par_rt_db_core::mutation` types (ARC-004
/// follow-up), re-exported here at their historical path so every existing
/// `crate::dsl::{Step, Transaction}` call site keeps resolving.
pub use par_rt_db_core::mutation::{Step, Transaction};

/// `Step::table()` is an extension trait rather than an inherent `impl`
/// because `Step` is now a foreign type (owned by `par_rt_db_core`) — the
/// orphan rule forbids `impl Step { .. }` here. Bring this trait into scope
/// alongside `Step` to keep the `step.table()` call syntax.
pub trait StepTableExt {
    /// The document table this step targets, or `None` for the schedule and
    /// workflow control-flow steps (they touch no documents; the per-step
    /// table-scope gate in `execute_txn` skips them, and `Step::Schedule` /
    /// `Step::StartWorkflow` check their NESTED steps recursively via
    /// `authorize_txn_tables` / `authorize_spec_tables` instead).
    fn table(&self) -> Option<&str>;
}

impl StepTableExt for Step {
    fn table(&self) -> Option<&str> {
        match self {
            Step::Insert { table, .. }
            | Step::InsertMany { table, .. }
            | Step::UpsertMany { table, .. }
            | Step::Patch { table, .. }
            | Step::AdjustCounter { table, .. }
            | Step::Replace { table, .. }
            | Step::Delete { table, .. }
            | Step::ExpectVersion { table, .. }
            | Step::ExpectFields { table, .. }
            | Step::ExpectAbsent { table, .. }
            | Step::ExpectNoMatch { table, .. }
            | Step::Upsert { table, .. }
            | Step::PatchByQuery { table, .. }
            | Step::DeleteByQuery { table, .. }
            | Step::Undelete { table, .. } => Some(table),
            Step::ExpectBefore { .. }
            | Step::Schedule { .. }
            | Step::CancelSchedule { .. }
            | Step::StartWorkflow { .. }
            | Step::CancelWorkflow { .. } => None,
        }
    }
}

/// SQL bind for an eq-lookup value, typed per the index field's `FieldType`
/// (`Optional` unwrapped). Prefix-friendly: callers may supply 0..=all of an
/// index's fields; full-arity enforcement is the caller's responsibility.
///
/// `Clone` + `PartialEq` are derived so `subs::IndexedRead` can store typed
/// binds (cloned from a query at registration) and compare a written doc's
/// typed field value against the wanted bind in `in_window`. `Eq` is NOT
/// derived: the `Num(f64)` arm admits NaN, which has no total order; the
/// binds compared here always originate from JSON (which cannot carry NaN),
/// so `PartialEq` is sound for the membership test.
#[derive(Debug, Clone, PartialEq)]
pub enum EqBind {
    Text(String),
    Num(f64),
    Bool(bool),
    I64(i64),
}

impl EqBind {
    /// The cast a placeholder carries for this bind. sqlx caches prepared
    /// statements by SQL text along with their parameter types, so the text has
    /// to differ once a migration changes a column's type; without it a warm
    /// connection sends the new encoding to the old parameter. Text stays bare.
    pub(crate) fn cast(&self) -> &'static str {
        match self {
            EqBind::Text(_) => "",
            EqBind::Num(_) => "::float8",
            EqBind::Bool(_) => "::boolean",
            EqBind::I64(_) => "::bigint",
        }
    }
}

/// Resolves `eq` (a prefix of `index`'s fields, 0..=all) into typed SQL binds.
/// Arity beyond the index's field count is a `BadRequest`; exact-arity
/// enforcement for Task 5's call sites happens in `eq_lookup`.
pub(crate) fn eq_binds(
    table: &TableDef,
    index: &IndexDef,
    eq: &[serde_json::Value],
) -> Result<Vec<EqBind>, RtDbError> {
    if eq.len() > index.fields.len() {
        return Err(RtDbError::bad_request(format!(
            "index '{}' expects at most {} eq value(s), got {}",
            index.name,
            index.fields.len(),
            eq.len()
        )));
    }

    index
        .fields
        .iter()
        .zip(eq.iter())
        .map(|(field_name, value)| {
            let field_type = table.fields.get(field_name).ok_or_else(|| {
                RtDbError::internal(format!("index references unknown field '{field_name}'"))
            })?;
            eq_bind_for(field_type, value)
        })
        .collect()
}

/// Shared with `query.rs`, which reuses this to type range-bound (`gt`/`gte`/`lt`/`lte`)
/// values the same way `eq` values are typed here.
/// The exact i64 reading of an INTEGRAL JSON number: `0.0`, `2.0` etc.
/// (serde parses them as f64, so `as_i64` misses them). Integral f64s are
/// exact only through 2^53 — a larger integral float (e.g. `i64::MAX as f64`)
/// names no distinct integer, so it is a kind error rather than a rounded
/// bind. RT-002: this is what makes `eq 0.0` keep matching int64 `0` on both
/// paths.
pub(crate) fn integral_f64_to_i64(value: &serde_json::Value) -> Option<i64> {
    let f = value.as_f64()?;
    if f.fract() != 0.0 || f.abs() > 9_007_199_254_740_992.0 {
        return None;
    }
    Some(f as i64)
}

pub(crate) fn eq_bind_for(ty: &FieldType, value: &serde_json::Value) -> Result<EqBind, RtDbError> {
    let (pg_type, _nullable) = indexed_column_type(ty)?;
    match pg_type {
        "text" => match value.as_str() {
            Some(s) if s.contains('\0') => Err(RtDbError::bad_request(
                "eq value contains NUL (U+0000), which Postgres text/jsonb cannot store",
            )),
            Some(s) => Ok(EqBind::Text(s.to_string())),
            None => Err(RtDbError::bad_request("eq value must be a string")),
        },
        "double precision" => value
            .as_f64()
            .map(EqBind::Num)
            .ok_or_else(|| RtDbError::bad_request("eq value must be a number")),
        "bigint" => value
            .as_str()
            .and_then(crate::schema::parse_canonical_int64)
            .or_else(|| value.as_i64())
            .or_else(|| integral_f64_to_i64(value))
            .map(EqBind::I64)
            .ok_or_else(|| {
                RtDbError::bad_request("eq value must be an int64 string or integer number")
            }),
        "boolean" => value
            .as_bool()
            .map(EqBind::Bool)
            .ok_or_else(|| RtDbError::bad_request("eq value must be a boolean")),
        other => Err(RtDbError::internal(format!(
            "unexpected pg type '{other}' for eq bind"
        ))),
    }
}

/// Whether `uid` may access a row given the table's declared `ownerField`
/// and/or `collaboratorsField`: true when `uid` matches the doc's owner field
/// OR appears in the doc's collaborators array. A missing/null owner field and
/// a missing/null/empty/non-array collaborators array are treated as no-match.
/// Shared by the read path's point-read filter and the write path's pre-check
/// so OR-enforcement stays consistent across reads, writes, and subscriptions
/// (subscriptions re-run `execute_query`, which carries the same semantics).
pub fn row_visible_to(
    doc: &serde_json::Value,
    owner_field: Option<&str>,
    collab_field: Option<&str>,
    uid: &str,
) -> bool {
    let owner_match = owner_field
        .and_then(|f| doc.get(f))
        .and_then(|v| v.as_str())
        .is_some_and(|s| s == uid);
    let collab_match = collab_field
        .and_then(|f| doc.get(f))
        .and_then(|v| v.as_array())
        .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some(uid)));
    owner_match || collab_match
}

// ============ Doc-level filter evaluator (model C `authorize`) ============

/// Resolves a principal marker to its `Value`: `{"$user": true}` → the caller's
/// `user_id`, `{"$email": true}` → the caller's `email`. A marker whose
/// principal field is `None` (a `Machine`/admin/scheduled caller) resolves to
/// `Null`, which cannot equal any non-null doc field — i.e. the predicate
/// silently fails to match, the safe over-approximation. Non-marker values pass
/// through unchanged.
pub(crate) fn resolve_value(v: &serde_json::Value, ctx: &PrincipalCtx) -> serde_json::Value {
    if let serde_json::Value::Object(map) = v
        && map.len() == 1
    {
        if let Some(true) = map.get("$user").and_then(|x| x.as_bool()) {
            return ctx
                .user_id
                .clone()
                .map(serde_json::Value::String)
                .unwrap_or(serde_json::Value::Null);
        }
        if let Some(true) = map.get("$email").and_then(|x| x.as_bool()) {
            return ctx
                .email
                .clone()
                .map(serde_json::Value::String)
                .unwrap_or(serde_json::Value::Null);
        }
    }
    v.clone()
}

/// Orders two JSON scalars: numbers as jsonb does (`cmp_numbers`), strings as `str`, booleans as
/// `bool`. `None` for any other pairing.
fn cmp_json(a: &serde_json::Value, b: &serde_json::Value) -> Option<Ordering> {
    if let (serde_json::Value::Number(an), serde_json::Value::Number(bn)) = (a, b) {
        return par_rt_db_core::engine::cmp_numbers(an, bn);
    }
    if let (Some(as_), Some(bs)) = (a.as_str(), b.as_str()) {
        return Some(as_.cmp(bs));
    }
    if let (Some(ab), Some(bb)) = (a.as_bool(), b.as_bool()) {
        return Some(ab.cmp(&bb));
    }
    None
}

/// Orders two binds of one kind, as the typed SQL comparison does.
fn cmp_binds(a: &EqBind, b: &EqBind) -> Option<Ordering> {
    match (a, b) {
        (EqBind::Text(x), EqBind::Text(y)) => Some(x.cmp(y)),
        (EqBind::Num(x), EqBind::Num(y)) => x.partial_cmp(y),
        (EqBind::Bool(x), EqBind::Bool(y)) => Some(x.cmp(y)),
        (EqBind::I64(x), EqBind::I64(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

/// Whether SQL compares `field` as a typed scalar: an indexed column, or a
/// declared scalar extracted from jsonb. Every other type compares as jsonb.
fn compares_typed(table: &TableDef, field: &str, ty: &FieldType) -> bool {
    let inner = match ty {
        FieldType::Optional { inner } => inner.as_ref(),
        _ => ty,
    };
    indexed_column_type(ty).is_ok()
        && (matches!(
            inner,
            FieldType::String
                | FieldType::Id { .. }
                | FieldType::Number
                | FieldType::Int64
                | FieldType::Boolean
        ) || table
            .indexes
            .iter()
            .any(|index| index.fields.iter().any(|f| f == field)))
}

/// Compares the stored `field` with one predicate value the way the SQL scan
/// does. The outer `None` is SQL NULL (a null or absent side, or one that does
/// not convert to the declared scalar type): no operator matches it, `neq`
/// included. `Some(None)` is two comparable values of different kinds, which
/// only `neq` matches.
fn compare_field(
    table: &TableDef,
    doc: &serde_json::Value,
    field: &str,
    value: &serde_json::Value,
    ctx: &PrincipalCtx,
) -> Option<Option<Ordering>> {
    let stored = doc.get(field).filter(|v| !v.is_null())?;
    let value = resolve_value(value, ctx);
    if value.is_null() {
        return None;
    }
    match table.fields.get(field) {
        Some(ty) if compares_typed(table, field, ty) => {
            let stored = eq_bind_for(ty, stored).ok()?;
            let value = eq_bind_for(ty, &value).ok()?;
            cmp_binds(&stored, &value).map(Some)
        }
        _ => Some(cmp_json(stored, &value)),
    }
}

/// Evaluates `expr` against an in-memory `doc` with principal markers resolved
/// against `ctx`. This is the Rust-level counterpart to the SQL `compile_filter`
/// path, used where a doc is already materialized: point-reads, write
/// pre-checks, and insert verification (Tasks 7-9).
///
/// Comparisons follow the declared field type in `table` (`compare_field`), so
/// int64 decimal strings order as numbers and `5` equals `5.0`. It is a
/// pure boolean; the caller decides the security default on a `false` result
/// (Forbidden for writes, excluded for reads) — `filter_matches` does NOT
/// decide Forbidden vs. filter.
///
/// `Contains` uses deep equality (`Value ==`) to match the three clients'
/// in-memory evaluators (Task 2). The server's SQL path compiles to jsonb `?`,
/// a text-level containment test; the two agree for scalar/string array
/// elements — the only realistic auth case (e.g. `$user ∈ doc.editors[]`).
///
/// `Not` note: `Not(Eq { field, value })` when `field` is absent evaluates the
/// inner `Eq` to `false`, so `Not` yields `true` (the row is visible). The SQL
/// compile path (`compile_filter_node`) matches this: it emits
/// `NOT COALESCE((<inner>), FALSE)`, so a NULL inner result (absent field) is
/// coerced to FALSE before negation, yielding TRUE = row visible (SEC-117).
/// The two evaluators agree over absent fields — this is load-bearing for
/// `authorize` predicates, which use `filter_matches` on the write path and the
/// SQL compile on the read path; a divergence there was an auth bypass.
/// Reviewers adding a new comparison variant must keep both arms consistent.
pub fn filter_matches(
    doc: &serde_json::Value,
    expr: &FilterExpr,
    ctx: &PrincipalCtx,
    table: &TableDef,
) -> bool {
    let cmp = |field: &str, value: &serde_json::Value| compare_field(table, doc, field, value, ctx);
    let matches = |e: &FilterExpr| filter_matches(doc, e, ctx, table);
    match expr {
        FilterExpr::Eq { field, value } => cmp(field, value) == Some(Some(Ordering::Equal)),
        FilterExpr::Neq { field, value } => {
            cmp(field, value).is_some_and(|o| o != Some(Ordering::Equal))
        }
        FilterExpr::Gt { field, value } => cmp(field, value) == Some(Some(Ordering::Greater)),
        FilterExpr::Gte { field, value } => matches!(
            cmp(field, value),
            Some(Some(Ordering::Greater | Ordering::Equal))
        ),
        FilterExpr::Lt { field, value } => cmp(field, value) == Some(Some(Ordering::Less)),
        FilterExpr::Lte { field, value } => matches!(
            cmp(field, value),
            Some(Some(Ordering::Less | Ordering::Equal))
        ),
        FilterExpr::In { field, values } => values
            .iter()
            .any(|v| cmp(field, v) == Some(Some(Ordering::Equal))),
        FilterExpr::And { exprs } => exprs.iter().all(matches),
        FilterExpr::Or { exprs } => exprs.iter().any(matches),
        // `Not` inverts the inner boolean. The SQL compile path emits
        // `NOT COALESCE((<inner>), FALSE)` so a NULL inner (absent field)
        // becomes FALSE→TRUE here and on SQL — the two agree (SEC-117).
        FilterExpr::Not { expr } => !matches(expr),
        FilterExpr::Contains { field, value } => doc
            .get(field)
            .and_then(|v| v.as_array())
            .is_some_and(|arr| arr.iter().any(|v| v == &resolve_value(value, ctx))),
        FilterExpr::Exists { field } => doc.get(field).is_some_and(|v| !v.is_null()),
        // Unreachable through validation: relative-time predicates are
        // by-query-only (accepted with `allow_relative_time = true` there,
        // rejected in authorize / case-when / read filters), and
        // `filter_matches` evaluates only authorize predicates and case
        // whens. `false` is the fail-closed answer if one ever reaches here
        // anyway (deny the write / take the `otherwise` branch).
        FilterExpr::OlderThan { .. } => false,
    }
}
