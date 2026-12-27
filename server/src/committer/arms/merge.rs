//! The `RunMergeUsers` arm: re-homing an anonymous user's rows.

use crate::committer::*;

/// FM-27 committer arm: per table, select candidate rows whose
/// principal-bearing fields reference `anon_id`, rewrite the docs in Rust,
/// and apply per-row updates via `txn::apply_update` (recomputing indexed
/// columns + bumping version). A unique-index collision on one row (surfaced
/// by the sqlx→RtDbError mapping as `ErrorCode::Conflict`) skips that row
/// into `conflicts` and continues. Publishes through `publish_taps` with
/// `source = "merge"`, `owner = None` (system-initiated) so subscriptions,
/// op-feed, audit, and webhooks all fire.
///
/// Single-writer invariant: document writes happen only here, inside the
/// serialized committer turn. Each row's rewrite runs in its OWN transaction
/// together with its change-log row (see `change_log::append`), so a per-row
/// 23505 aborts only that row while every committed row is change-feed
/// observable; each successful row is captured on the `WriteSet` with
/// before/after values so `fan_out`'s window checks see the doc crossing an
/// eq boundary (a re-stamp is exactly that).
///
/// Quiesce (RT-618): the fence refuses the first row with `READ_ONLY`.
///
/// Abort semantics: per-row transactions make restamps before a mid-merge
/// failure (any non-conflict error) durable individually. The abort path
/// therefore does NOT return early — it breaks out of the loops, publishes
/// `publish_taps` + the metric for everything that committed, and only then
/// returns the recorded error. Returning without publishing
/// would leave live subscriptions stale (no `fan_out` ran at all, so the
/// verify-skip safety net cannot help) and silently skip the op-feed/audit/
/// webhook taps — violating the "every durable write publishes here" contract.
pub(in crate::committer) async fn handle_merge_users(
    ctx: &CommitterCtx,
    anon_id: &str,
    real_id: &str,
) -> Result<crate::merge::MergeDbResult, RtDbError> {
    use crate::merge::{
        FieldKind, MergeConflict, MergeDbResult, principal_bearing_fields, rewrite_doc,
    };

    let schema = ctx.schemas.get(&ctx.pool, &ctx.db).await?;
    let pg_schema_name = crate::ddl::pg_schema(&ctx.db);
    let mut result = MergeDbResult::default();
    let mut write_set = WriteSet::default();
    let mut restamped = 0usize;
    let mut abort: Option<RtDbError> = None;
    // RT-618: every row transaction is fenced on the generation read here, so
    // a quiesced database is left alone. One with nothing to restamp still
    // answers Ok.
    let (_, generation) = crate::db::quiesce_admission(&ctx.pool, &ctx.db).await?;

    for (table_name, table_def) in &schema.tables {
        let fields = principal_bearing_fields(table_def);
        if fields.is_empty() {
            continue;
        }
        let indexed = crate::ddl::indexed_fields(table_def);
        let table_ident = crate::ddl::pg_table(table_name);

        // One predicate per principal-bearing field, OR-joined; each binds the
        // anon uid once. Scalar fields use their typed f_ column when indexed,
        // else the jsonb doc path; arrays use jsonb containment.
        let mut predicates: Vec<String> = Vec::new();
        let mut binds = 0usize;
        for pf in &fields {
            binds += 1;
            let ph = format!("${binds}");
            predicates.push(match pf.kind {
                FieldKind::Scalar if indexed.contains(&pf.field) => {
                    format!("\"{}\" = {ph}", crate::ddl::pg_col(&pf.field))
                }
                FieldKind::Scalar => {
                    format!("\"doc\"->'{}' = to_jsonb({ph}::text)", pf.field)
                }
                FieldKind::Array => {
                    format!("\"doc\"->'{}' @> to_jsonb({ph}::text)", pf.field)
                }
            });
        }
        // RT-617: a soft-deleted row is restamped but never published or
        // logged; consumers were already told it is gone.
        let deleted = if table_def.soft_delete {
            "\"deleted_at\" IS NOT NULL"
        } else {
            "FALSE"
        };
        let sql = format!(
            "SELECT \"id\", \"doc\", \"created_at\", {deleted} \
             FROM \"{pg_schema_name}\".\"{table_ident}\" WHERE {}",
            predicates.join(" OR ")
        );
        let mut query =
            sqlx::query_as::<_, (String, serde_json::Value, i64, bool)>(sqlx::AssertSqlSafe(sql));
        for _ in 0..binds {
            query = query.bind(anon_id);
        }
        let rows = match query.fetch_all(&ctx.pool).await {
            Ok(rows) => rows,
            Err(err) => {
                // Dropped-db guard, mirroring handle_reaper's tolerance: a db
                // removed mid-merge loses its schema — return what restamped.
                if matches!(database_exists(&ctx.pool, &ctx.db).await, Ok(false)) {
                    break;
                }
                // Db alive but the scan failed: abort rather than skip — a skipped
                // table's docs would be permanently stranded after the orchestrator's
                // guarded anon delete (the anon id would no longer exist).
                tracing::error!(
                    db = %ctx.db, table = %table_name, error = %err,
                    "merge: table scan failed; aborting so earlier restamps still publish"
                );
                abort = Some(err.into());
                break;
            }
        };

        let mut table_count = 0usize;
        for (id, doc_value, created_at, soft_deleted) in rows {
            let serde_json::Value::Object(mut doc) = doc_value else {
                continue;
            };
            // Snapshot the pre-rewrite body first: `fan_out`'s window checks
            // need the before-state (anon uid) to see the doc LEAVING an eq
            // window — a before==after capture would let a skip fire.
            let pre_doc = doc.clone();
            if !rewrite_doc(&mut doc, &fields, anon_id, real_id) {
                continue;
            }
            // This path bypasses the `do_*` write functions, so computed
            // stamping runs here too — a computed expr over a principal-
            // bearing field must see the rewritten uid, never the pre-merge
            // one. A stamp failure follows the same abort contract as a
            // failing apply_update below: rows already committed still
            // publish.
            let doc = match crate::txn::stamp_computed(table_def, doc, now_ms()) {
                Ok(doc) => doc,
                Err(err) => {
                    abort = Some(err);
                    break;
                }
            };
            // Change-feed contract: each row's rewrite commits in its OWN
            // transaction together with its change-log row — a committed
            // restamp is observable, a rolled-back one leaves nothing behind.
            // The per-row scope preserves the abort contract below exactly
            // (a 23505 Conflict skips only this row; earlier rows stay
            // committed and publish).
            let mut tx = match ctx.pool.begin().await {
                Ok(tx) => tx,
                Err(err) => {
                    abort = Some(err.into());
                    break;
                }
            };
            // Outside the block below: a fence that cannot get the key answers
            // CONFLICT, which must not read as a unique-index collision.
            if let Err(err) =
                crate::txn::lock_quiesce_fenced(&mut tx, &ctx.db, generation, false).await
            {
                abort = Some(err);
                break;
            }
            let mut row_ws = WriteSet::default();
            // Rewrite + change-log stamp as one fallible unit: a failure at
            // either point rolls the row's transaction back wholesale.
            let outcome = async {
                crate::txn::apply_update(
                    &mut tx,
                    &pg_schema_name,
                    table_def,
                    table_name,
                    &id,
                    &doc,
                )
                .await?;
                if soft_deleted {
                    return Ok(());
                }
                row_ws.touch(table_name, &id, OpKind::Patch);
                row_ws.capture_doc(
                    table_name,
                    &id,
                    Some(Some(&pre_doc)),
                    Some(Some(&doc)),
                    Some(created_at),
                );
                crate::change_log::append(&mut tx, &pg_schema_name, &schema, &row_ws).await
            }
            .await;
            match outcome {
                Ok(()) => match tx.commit().await {
                    Ok(()) => {
                        write_set.tables.extend(row_ws.tables);
                        write_set.docs.extend(row_ws.docs);
                        write_set.ops.append(&mut row_ws.ops);
                        write_set.doc_values.extend(row_ws.doc_values);
                        table_count += 1;
                    }
                    Err(err) => {
                        abort = Some(err.into());
                        break;
                    }
                },
                // 23505: the restamped row would collide with a row the
                // real user already owns. Skip, report, keep going. The
                // dropped tx leaves this row's rewrite and change row
                // uncommitted together.
                Err(err) if err.code == crate::error::ErrorCode::Conflict => {
                    tracing::warn!(
                        db = %ctx.db, table = %table_name, id = %id,
                        "merge: unique conflict, row keeps anon owner"
                    );
                    result.conflicts.push(MergeConflict {
                        table: table_name.clone(),
                        id,
                    });
                }
                Err(err) => {
                    // Non-conflict failure: stop restamping, but the rows that
                    // already committed must still publish below — see the
                    // abort-semantics note on this fn. Breaks the ROW loop
                    // only, so this table's bookkeeping below still runs.
                    abort = Some(err);
                    break;
                }
            }
        }
        if table_count > 0 {
            result.tables.insert(table_name.clone(), table_count);
            restamped += table_count;
        }
        // After the aborted table's bookkeeping, stop walking further tables.
        if abort.is_some() {
            break;
        }
    }

    if !write_set.ops.is_empty() {
        publish_taps(ctx, &schema, &write_set, None, "merge", true, false).await;
    }
    for _ in 0..restamped {
        ctx.metrics.record_merge_doc();
    }
    if let Some(err) = abort {
        tracing::error!(
            db = %ctx.db, error = %err,
            "merge: aborted mid-way; taps were still published for the rows that committed"
        );
        return Err(err);
    }
    Ok(result)
}
