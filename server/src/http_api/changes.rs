//! The durable per-db change feed: `GET /api/db/{db}/changes`
//! (ARC-008 split; pure move from the former single-file `http_api.rs`).

use serde::Deserialize;
use std::sync::Arc;

use crate::http_api::ApiPath;
use axum::Json;
use axum::extract::State;

use crate::AppState;
use crate::auth::Principal;
use crate::error::RtDbError;
use crate::http_api::ApiQuery;
use crate::http_api::authed;
use crate::rate_limit::check_http_rate_limits;
use axum::http::HeaderMap;

/// GET /api/db/{db}/schema — the pushed `SchemaDef`, authorized with the same
/// per-db bearer the query/mutate routes accept (machine token or session).
/// Field metadata only — no document bytes — so a table-scoped token may read
/// the full def; the tables it cannot touch are already enforced per step.
/// Query params for `GET /api/db/{db}/changes`.
#[derive(Debug, Deserialize)]
pub(crate) struct ChangesQuery {
    /// Return ops with `seq` strictly greater than this. Omitted starts at
    /// the oldest retained row, whatever has been trimmed (RT-623).
    since: Option<i64>,
    /// Restrict the page to one table. `nextSeq`/`head` stay global.
    table: Option<String>,
    /// Page size (default 500, clamped to 1000).
    limit: Option<i64>,
}

/// `GET /api/db/{db}/changes?since=&table=&limit=` — the resumable per-db
/// change feed. Machine tokens only (the feed's consumer is HTTP-only
/// machines/agents; user-principal per-row filtering is future work). Op
/// filtering uses the same `authorize_table` gate as every other executor
/// surface — `tables: None` AND `Some([])` mean unrestricted — plus
/// `scope_change_row` for an owner-scoped token. An impossible
/// cursor (older than retention, or ahead of the log) is a typed
/// `CURSOR_EXPIRED`, never an empty success — see the design spec.
pub(crate) async fn changes_handler(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    ApiPath(db): ApiPath<String>,
    ApiQuery(query): ApiQuery<ChangesQuery>,
) -> Result<Json<crate::protocol::ChangeFeedResponse>, RtDbError> {
    let principal = authed(&state, &headers, &db).await?;
    let Principal::Machine { .. } = &principal else {
        return Err(RtDbError::forbidden("change feed requires a machine token"));
    };
    check_http_rate_limits(&state, &principal, &db, 1).await?;
    // Idempotent: covers old dbs and replicas whose committer never ran —
    // a read must never 500 on a missing table, and must seed the head row.
    crate::change_log::ensure_table_cached(&state.pool, &db).await?;
    let head = crate::change_log::head(&state.pool, &db).await?;
    let since = query.since.unwrap_or(0);
    if since > head.seq {
        return Err(RtDbError::new(
            crate::error::ErrorCode::CursorExpired,
            format!(
                "cursor {since} is ahead of the log (head {}) — the database was replaced or rewound; resync by omitting since",
                head.seq
            ),
        ));
    }
    let limit = query.limit.unwrap_or(500).clamp(1, 1000);
    // Same table-allowlist gate the write path and query executor use.
    let principal_ctx = principal.row_ctx();
    // Keep reading until the filtered page is full, by rows or by bytes, or the
    // log is exhausted: SDK iterators advance from returned ops only, so a page
    // the filter emptied short of head would be re-requested forever.
    let mut ops = Vec::new();
    let mut kept_bytes = 0;
    let mut cursor = since;
    // Writes can commit between the head read and a page read, so the last
    // row read may be past `head` (RT-626).
    let mut read_through = head.seq;
    // An omitted `since` names no position, so the first page cannot expire.
    let mut positioned = query.since.is_some();
    let mut size = limit;
    let tables: Vec<String> = query.table.clone().into_iter().collect();
    let next_seq = loop {
        let page = crate::change_log::read_page_tables(
            &state.pool,
            &db,
            cursor,
            &tables,
            size,
            crate::change_log::PAGE_BYTES - kept_bytes,
        )
        .await?;
        // Expired test BEFORE the table filter — a filtered page can be short
        // while trimmed rows sit between the cursor and the window.
        if let Some(min) = page.min_seq
            && std::mem::replace(&mut positioned, true)
            && cursor + 1 < min
        {
            return Err(RtDbError::new(
                crate::error::ErrorCode::CursorExpired,
                format!(
                    "cursor {cursor} predates the retention window (oldest retained seq {min}) — resync: omit since to read head, snapshot by query, then resume from head"
                ),
            ));
        }
        let last_read = page.ops.last().map(|op| op.seq);
        if let Some(seq) = last_read {
            read_through = read_through.max(seq);
        }
        let scoped_schema = scope_schema(&state.pool, &db, &principal_ctx).await?;
        let mut full = false;
        for op in page
            .ops
            .into_iter()
            .filter(|op| crate::auth::authorize_table(&principal_ctx, &op.table).is_ok())
            .filter_map(|op| scope_change_row(scoped_schema.as_ref(), &principal_ctx, op))
        {
            kept_bytes += op.doc_bytes;
            ops.push(op);
            full = ops.len() >= limit as usize || kept_bytes >= crate::change_log::PAGE_BYTES;
            if full {
                break;
            }
        }
        if full {
            break ops.last().map_or(head.seq, |op| op.seq);
        }
        let Some(seq) = last_read.filter(|_| page.more) else {
            break read_through;
        };
        cursor = seq;
        size = 1000;
    };
    Ok(Json(crate::protocol::ChangeFeedResponse {
        ops,
        next_seq,
        head: read_through,
        log_id: head.log_id,
    }))
}

/// The schema [`scope_change_row`] judges a page by, `None` for an unscoped
/// context. Call it AFTER reading the page: it bypasses the schema cache, which
/// the committer refreshes only once a migration has committed, so rows the
/// migration logged are never judged by the `ownerField` they no longer have.
/// Rows from before the migration may be judged by the new one; every document
/// it rewrote has a later row that carries the outcome.
pub(crate) async fn scope_schema(
    pool: &sqlx::PgPool,
    db: &str,
    ctx: &crate::auth::PrincipalCtx,
) -> Result<Option<crate::schema::SchemaDef>, RtDbError> {
    if ctx.owner_scope.is_none() {
        return Ok(None);
    }
    crate::db::load_schema(pool, db)
        .await?
        .map(Some)
        .ok_or_else(|| RtDbError::not_found("no schema pushed"))
}

/// PA-008 (RT-291 / RT-294): the change-feed op as the caller's owner scope
/// sees it, for both the HTTP feed (`changes_handler`) and the WS durable feed
/// (`ws_feed`). An unscoped context (callers load `schema` only when
/// `ctx.owner_scope.is_some()`) sees every op unchanged. A scoped token never
/// sees documents of tables without an `ownerField`. An op whose post-image
/// belongs to the scope passes unchanged; an op that took a row away from the
/// scope (a delete, or a reassignment to another owner) becomes a `delete` with
/// no doc, so the consumer drops its copy (RT-421); everything else is omitted,
/// including rows logged before the pre-image owner was recorded.
pub(crate) fn scope_change_row(
    schema: Option<&crate::schema::SchemaDef>,
    ctx: &crate::auth::PrincipalCtx,
    op: crate::change_log::ChangeRow,
) -> Option<crate::change_log::ChangeRow> {
    let (Some(schema), Some(scope)) = (schema, ctx.owner_scope.as_deref()) else {
        return Some(op);
    };
    // `None` for a table a migration dropped or left without an owner: no row
    // there can be in scope, but the ones taken from it still end as deletes.
    let post_owner = schema
        .tables
        .get(&op.table)
        .and_then(|def| op.doc.as_ref()?.get(def.owner_field.as_deref()?)?.as_str());
    if post_owner == Some(scope) {
        Some(op)
    } else if op.pre_owner.as_deref() == Some(scope) {
        Some(crate::change_log::ChangeRow {
            kind: crate::change_log::kind_str(crate::txn::OpKind::Delete).to_string(),
            doc: None,
            doc_bytes: 0,
            ..op
        })
    } else {
        None
    }
}
