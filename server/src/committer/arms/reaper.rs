//! The `RunReaper` arm: TTL expiry sweeps, which are durable writes.

use crate::committer::*;
use std::collections::{HashMap, HashSet};

/// Full batches a cursor position is carried through before a sweep selects
/// from the oldest again.
const CURSOR_MAX_BATCHES: u8 = 8;

/// Per table, where the previous full batch of the cascade branch ended: its
/// last row `(ttl value as text, id)`, and the number of full batches that
/// position has been carried through. The next sweep selects after it, so rows
/// a `restrict` child holds cannot keep the rest of the table from expiring.
pub(in crate::committer) type ReaperCursors = HashMap<String, ReaperCursor>;

/// One table's cursor. It ages: a table that gains at least `ttl_batch`
/// expired rows per sweep always has rows after the position, so the cursor
/// would never wrap to a row an earlier sweep failed to delete.
pub(in crate::committer) struct ReaperCursor {
    position: (String, String),
    carried: u8,
}

/// Runs one TTL reaper sweep. For each table with `ttl`, batch-deletes expired
/// rows and publishes through the four tap sites with `source = "ttl"`. TTL
/// deletes are system-initiated (`owner = None`), bypassing per-row auth like
/// scheduled jobs. Fire-and-forget — errors are logged, not surfaced; a failed
/// delete is selected again within `CURSOR_MAX_BATCHES` sweeps. Each table's
/// delete is an independent statement so one table's failure does not abort
/// the others.
///
/// Single-writer invariant: this runs inside the committer task's serialized
/// turn. It issues the DELETE directly (not via `execute_txn`) because TTL
/// expiry is not a client mutation — there is no idempotency key, no owner
/// pre-check, and no per-step result to return. A delete captures no
/// `doc_values`, so `fan_out` table-level re-runs (sound over-approximation).
pub(in crate::committer) async fn handle_reaper(
    ctx: &CommitterCtx,
    admission_epoch: i64,
    cursors: &mut ReaperCursors,
) -> Result<(), RtDbError> {
    let (quiesced_at_admission, admission_generation) =
        crate::db::quiesce_admission(&ctx.read_pool, &ctx.db).await?;
    if quiesced_at_admission {
        return Ok(());
    }
    let schema = ctx.schemas.get(&ctx.pool, &ctx.db).await?;
    let now = now_ms();
    let mut write_set = WriteSet::default();
    // A quiesce or admission fence ends the sweep early. It breaks out rather
    // than returning, so the tail publishes what already committed (RT-627).
    let mut interrupted = Ok(());
    'tables: for (table_name, table_def) in &schema.tables {
        let Some(ttl) = &table_def.ttl else {
            continue;
        };
        let pg_schema_name = crate::ddl::pg_schema(&ctx.db);
        let table_ident = crate::ddl::pg_table(table_name);
        let col = crate::ddl::pg_col(&ttl.field);
        // FM-33: when some table declares an `onDelete` field referencing this
        // one, a bulk DELETE would strand (cascade/setNull) or ignore
        // (restrict) the children. Select the expired batch, then per-row
        // cascade with `force_hard = true` — TTL expiry is a real delete even
        // on a softDelete table; the reaper is the collector of last resort.
        if crate::txn::has_on_delete_children(&schema, table_name) {
            // The column is bigint or double precision; the cursor carries its
            // value as text and casts it back.
            let col_type = match table_def.fields.get(&ttl.field) {
                Some(ty) => match crate::schema::indexed_column_type(ty) {
                    Ok((col_type, _)) => col_type,
                    Err(e) => {
                        tracing::warn!(db = %ctx.db, table = %table_name, error = %e,
                            "ttl reaper select failed");
                        continue;
                    }
                },
                None => continue,
            };
            // A position carried through `CURSOR_MAX_BATCHES` full batches is
            // left out this sweep, which selects from the oldest: every row it
            // passed has waited that long for a retry. At most one sweep out of
            // `CURSOR_MAX_BATCHES` reclaims nothing, and only where that many
            // undeletable rows are the oldest.
            let carried = cursors.get(table_name).map_or(0, |cursor| cursor.carried);
            let position = if carried >= CURSOR_MAX_BATCHES {
                None
            } else {
                cursors.get(table_name)
            };
            let batch = select_expired(
                ctx,
                &format!("\"{pg_schema_name}\".\"{table_ident}\""),
                &col,
                col_type,
                now,
                position.map(|cursor| &cursor.position),
            )
            .await;
            let ids = match batch {
                Ok(rows) => rows,
                Err(e) => {
                    if matches!(
                        crate::db::database_exists(&ctx.read_pool, &ctx.db).await,
                        Ok(false)
                    ) {
                        return Ok(());
                    }
                    tracing::warn!(
                        db = %ctx.db, table = %table_name, error = %e,
                        "ttl reaper select failed"
                    );
                    // A cursor taken before the column changed type may no
                    // longer cast, so the next sweep starts from the oldest.
                    cursors.remove(table_name);
                    continue;
                }
            };
            let next_cursor = ids
                .last()
                .filter(|_| i64::try_from(ids.len()).is_ok_and(|n| n >= ctx.ttl_batch))
                .map(|last| ReaperCursor {
                    position: last.clone(),
                    // A sweep that started from the oldest counts anew.
                    carried: if carried >= CURSOR_MAX_BATCHES {
                        1
                    } else {
                        carried + 1
                    },
                });
            if ids.is_empty() {
                cursors.remove(table_name);
                continue;
            }
            let Ok(mut conn) = ctx.pool.acquire().await else {
                continue;
            };
            // `visited` is shared across the sweep so a row already cascaded
            // by an earlier expired row's cascade is skipped, not an error;
            // the budget is fresh per initiating row (`MAX_CASCADE_ROWS` is
            // per initiating delete).
            let mut visited: HashSet<(String, String)> = HashSet::new();
            let mut reclaimed: u64 = 0;
            let mut blocked: u64 = 0;
            for (_, id) in ids {
                // One transaction per initiating row, so its deletes and their
                // change-log rows commit together (RT-421).
                let Ok(mut tx) = sqlx::Connection::begin(&mut *conn).await else {
                    break;
                };
                if sqlx::query("SELECT pg_advisory_xact_lock($1)")
                    .bind(crate::db::quiesce_key(&ctx.db))
                    .execute(&mut *tx)
                    .await
                    .is_err()
                    || crate::db::ensure_quiesce_generation(&mut tx, &ctx.db, admission_generation)
                        .await
                        .is_err()
                {
                    break 'tables;
                }
                if let Err(e) =
                    crate::db::ensure_admission_epoch(&mut tx, &ctx.db, admission_epoch).await
                {
                    interrupted = Err(e);
                    break 'tables;
                }
                let mut cascade_rows = 0usize;
                let mut row_ws = WriteSet::default();
                let mut row_visited = visited.clone();
                let mut cctx = crate::txn::CascadeCtx {
                    conn: &mut tx,
                    pg_schema_name: &pg_schema_name,
                    schema: &schema,
                    write_set: &mut row_ws,
                    visited: &mut row_visited,
                    force_hard: true,
                    caller: crate::txn::CascadeCaller::System,
                    over_budget: false,
                };
                let outcome =
                    crate::txn::delete_row_cascade(&mut cctx, table_name, &id, &mut cascade_rows)
                        .await;
                // An over-budget cascade commits the work before the limit, so
                // it converges over several sweeps, except that a single chain
                // deeper than the limit deletes nothing and never expires: the
                // budget ends before its first row. Any other failure drops
                // the transaction: a `restrict` child never goes away by
                // itself, so its siblings must not be deleted (RT-624).
                let over_budget = cctx.over_budget;
                let keep = outcome.is_ok() || over_budget;
                if keep {
                    let committed =
                        match crate::change_log::append(&mut tx, &pg_schema_name, &schema, &row_ws)
                            .await
                        {
                            Ok(()) => tx.commit().await.map_err(RtDbError::from),
                            Err(e) => {
                                let _ = tx.rollback().await;
                                Err(e)
                            }
                        };
                    match committed {
                        Ok(()) => {
                            visited = row_visited;
                            write_set.absorb(row_ws);
                        }
                        Err(e) => {
                            tracing::warn!(
                                db = %ctx.db, table = %table_name, doc_id = %id, error = %e,
                                "ttl reaper cascade commit failed; retrying next sweep"
                            );
                            continue;
                        }
                    }
                } else {
                    let _ = tx.rollback().await;
                }
                if let Err(e) = outcome {
                    // On the held connection: waiting on the pool here can
                    // wait on this sweep itself.
                    if matches!(
                        crate::db::database_exists_on(&mut *conn, &ctx.db).await,
                        Ok(false)
                    ) {
                        return Ok(());
                    }
                    // The failed row remains expired and is retried
                    // (at-least-once).
                    if e.code == crate::error::ErrorCode::Conflict && !over_budget {
                        blocked += 1;
                    } else {
                        tracing::warn!(
                            db = %ctx.db, table = %table_name, doc_id = %id, error = %e,
                            "ttl reaper cascade failed"
                        );
                    }
                } else {
                    reclaimed += 1;
                }
            }
            match next_cursor {
                Some(cursor) => cursors.insert(table_name.clone(), cursor),
                None => cursors.remove(table_name),
            };
            if blocked > 0 {
                tracing::warn!(
                    db = %ctx.db, table = %table_name, blocked,
                    "ttl reaper left expired rows that a child document holds"
                );
            }
            if reclaimed > 0 {
                // Per-pass observability (card 01a192a72c): one line per
                // reclaiming table pass, next to the `record_ttl_expired`
                // metric the same ops add to.
                tracing::info!(
                    db = %ctx.db, table = %table_name, reclaimed,
                    "ttl reaper pass reclaimed rows"
                );
            }
            continue;
        }
        // Change-feed contract: the batch delete and its change-log rows
        // commit together — a committed expiry is observable, a rolled-back
        // one leaves nothing behind.
        let Ok(mut tx) = ctx.pool.begin().await else {
            continue;
        };
        if sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(crate::db::quiesce_key(&ctx.db))
            .execute(&mut *tx)
            .await
            .is_err()
        {
            continue;
        }
        if crate::db::ensure_quiesce_generation(&mut tx, &ctx.db, admission_generation)
            .await
            .is_err()
        {
            let _ = tx.rollback().await;
            break;
        }
        if crate::db::ensure_admission_epoch(&mut tx, &ctx.db, admission_epoch)
            .await
            .is_err()
        {
            let _ = tx.rollback().await;
            break;
        }
        let deleted: Result<Vec<(String, Option<String>)>, _> =
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "DELETE FROM \"{pg_schema_name}\".\"{table_ident}\" WHERE id IN (
                 SELECT id FROM \"{pg_schema_name}\".\"{table_ident}\"
                 WHERE \"{col}\" IS NOT NULL AND \"{col}\" < $1
                 ORDER BY \"{col}\" LIMIT $2
             ) RETURNING id, doc->>$3::text"
            )))
            .bind(now)
            .bind(ctx.ttl_batch)
            .bind(table_def.owner_field.as_deref())
            .fetch_all(&mut *tx)
            .await;
        let rows = match deleted {
            Ok(rows) => rows,
            Err(e) => {
                // A dropped db removes the schema mid-sweep; treat as a no-op
                // exit like the scheduler/cleanup tasks do. The rollback
                // undoes the whole batch and frees the connection before
                // the check asks the pool for one.
                let _ = tx.rollback().await;
                if matches!(
                    crate::db::database_exists(&ctx.read_pool, &ctx.db).await,
                    Ok(false)
                ) {
                    return Ok(());
                }
                tracing::warn!(db = %ctx.db, table = %table_name, error = %e,
                    "ttl reaper delete failed"
                );
                continue;
            }
        };
        if rows.is_empty() {
            continue;
        }
        let mut batch_ws = WriteSet::default();
        let reclaimed = rows.len() as u64;
        for (id, owner) in rows {
            batch_ws.touch(table_name, &id, OpKind::Delete);
            batch_ws.capture_delete(table_name, &id, owner);
        }
        if let Err(e) =
            crate::change_log::append(&mut tx, &pg_schema_name, &schema, &batch_ws).await
        {
            tracing::warn!(db = %ctx.db, table = %table_name, error = %e,
                "ttl reaper change-log append failed; retrying next sweep"
            );
            continue;
        }
        if let Err(e) = tx.commit().await {
            tracing::warn!(db = %ctx.db, table = %table_name, error = %e,
                "ttl reaper batch commit failed; retrying next sweep"
            );
            continue;
        }
        // Per-pass observability (card 01a192a72c): one line per reclaiming
        // table pass, next to the `record_ttl_expired` metric.
        tracing::info!(
            db = %ctx.db, table = %table_name, reclaimed,
            "ttl reaper pass reclaimed rows"
        );
        write_set.tables.extend(batch_ws.tables);
        write_set.docs.extend(batch_ws.docs);
        write_set.ops.append(&mut batch_ws.ops);
    }
    if write_set.ops.is_empty() {
        return interrupted;
    }
    // Four-tap publication (fan_out → op-feed → audit → webhook). No quota
    // refresh — the reaper only frees storage. `owner = None`, `source = "ttl"`
    // (system-initiated expiry, no interactive principal). On the cascade path
    // the ops include the children (hard-deleted or setNull-patched), matching
    // the op-feed's per-durable-write contract.
    publish_taps(ctx, &schema, &write_set, None, "ttl", true, false).await;
    for _ in 0..write_set.ops.len() {
        ctx.metrics.record_ttl_expired();
    }
    interrupted
}

/// The next `ttl_batch` expired rows of `table` in `(ttl value, id)` order, as
/// `(value as text, id)`: those after `cursor`, or the oldest ones when there
/// is no cursor or nothing is left after it.
async fn select_expired(
    ctx: &CommitterCtx,
    table: &str,
    col: &str,
    col_type: &str,
    now: i64,
    cursor: Option<&(String, String)>,
) -> Result<Vec<(String, String)>, sqlx::Error> {
    let expired = format!(
        "SELECT \"{col}\"::text AS ttl_value, id FROM {table} \
         WHERE \"{col}\" IS NOT NULL AND \"{col}\" < $1"
    );
    let order = format!("ORDER BY \"{col}\", id LIMIT $2");
    if let Some((value, id)) = cursor {
        let rows: Vec<(String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "{expired} AND (\"{col}\", id) > ($3::{col_type}, $4) {order}"
        )))
        .bind(now)
        .bind(ctx.ttl_batch)
        .bind(value)
        .bind(id)
        .fetch_all(&ctx.pool)
        .await?;
        if !rows.is_empty() {
            return Ok(rows);
        }
    }
    sqlx::query_as(sqlx::AssertSqlSafe(format!("{expired} {order}")))
        .bind(now)
        .bind(ctx.ttl_batch)
        .fetch_all(&ctx.pool)
        .await
}
