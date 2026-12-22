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
    /// Return ops with `seq` strictly greater than this (default 0 = the
    /// oldest retained row).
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
/// `op_visible_to_owner_scope` for an owner-scoped token. An impossible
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
                "cursor {since} is ahead of the log (head {}) — the database was replaced or rewound; resync from 0",
                head.seq
            ),
        ));
    }
    let limit = query.limit.unwrap_or(500).clamp(1, 1000);
    // Same table-allowlist gate the write path and query executor use.
    let principal_ctx = principal.row_ctx();
    // PA-008 (RT-291): the owner scope needs each table's ownerField.
    let scoped_schema = if principal_ctx.owner_scope.is_some() {
        Some(state.schemas.get(&state.pool, &db).await?)
    } else {
        None
    };
    // Keep reading until the filtered page is full or the log is exhausted: SDK
    // iterators advance from returned ops only, so a page the filter emptied
    // short of head would be re-requested forever.
    let mut ops = Vec::new();
    let mut cursor = since;
    let mut size = limit;
    let next_seq = loop {
        let page =
            crate::change_log::read_page(&state.pool, &db, cursor, query.table.as_deref(), size)
                .await?;
        // Expired test BEFORE the table filter — a filtered page can be short
        // while trimmed rows sit between the cursor and the window.
        if let Some(min) = page.min_seq
            && cursor + 1 < min
        {
            return Err(RtDbError::new(
                crate::error::ErrorCode::CursorExpired,
                format!(
                    "cursor {cursor} predates the retention window (oldest retained seq {min}) — resync from 0"
                ),
            ));
        }
        let unread_after = page
            .ops
            .last()
            .map(|op| op.seq)
            .filter(|_| page.ops.len() as i64 == size);
        ops.extend(
            page.ops
                .into_iter()
                .filter(|op| crate::auth::authorize_table(&principal_ctx, &op.table).is_ok())
                .filter(|op| {
                    op_visible_to_owner_scope(scoped_schema.as_deref(), &principal_ctx, op)
                }),
        );
        if ops.len() >= limit as usize {
            ops.truncate(limit as usize);
            break ops.last().map_or(head.seq, |op| op.seq);
        }
        let Some(seq) = unread_after else {
            break head.seq.max(cursor);
        };
        cursor = seq;
        size = 1000;
    };
    Ok(Json(crate::protocol::ChangeFeedResponse {
        ops,
        next_seq,
        head: head.seq,
        log_id: head.log_id,
    }))
}

/// PA-008 (RT-291 / RT-294): whether a change-feed op is visible to the caller
/// under its owner scope, for both the HTTP feed (`changes_handler`) and the WS
/// durable feed (`ws_feed`). An unscoped/legacy context (callers load `schema`
/// only when `ctx.owner_scope.is_some()`) sees every op — the historical
/// behavior. A scoped token sees an op only when its table declares an
/// `ownerField` (ownerless tables are refused, matching `/api/query`'s 403) AND
/// the op's post-image carries that owner value equal to the scope. The log
/// stores no pre-image, so ownership of an op with `doc: null` cannot be proven:
/// all such ops are omitted, including deletes of the token's own rows. A row
/// reassigned to another owner likewise just stops appearing.
pub(crate) fn op_visible_to_owner_scope(
    schema: Option<&crate::schema::SchemaDef>,
    ctx: &crate::auth::PrincipalCtx,
    op: &crate::change_log::ChangeRow,
) -> bool {
    let (Some(schema), Some(scope)) = (schema, ctx.owner_scope.as_deref()) else {
        return true;
    };
    let Some(table_def) = schema.tables.get(&op.table) else {
        // An op on a table the schema no longer knows: a scoped token cannot
        // establish ownership, so omit it (fail closed).
        return false;
    };
    let Some(owner_field) = table_def.owner_field.as_deref() else {
        // Ownerless table: refused for a scoped token (matches
        // `authorize_owner_scope_table`); omit its ops from the feed.
        return false;
    };
    op.doc
        .as_ref()
        .and_then(|doc| doc.get(owner_field))
        .and_then(|v| v.as_str())
        == Some(scope)
}
