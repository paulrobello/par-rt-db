//! The `RunScheduled` arm: the scheduler's claimed-job execution.

use crate::committer::*;

/// Executes one claimed scheduled job through the normal write path and
/// finalizes its row. Best-effort finalize: the txn has already committed +
/// fanned out by the time we touch the row again, so a finalize failure is
/// logged, not propagated. `at-least-once` recovery (the scheduler's
/// `reset_running` on startup) handles the rare crash window between commit
/// and finalize.
// QA-005: everything after `ctx` is the claimed scheduled_txns row payload
// (id/kind/txn/cron/every_ms/tz/due_at/enqueuer) plus the fire-time epoch —
// the context threading already lives in `CommitterCtx`.
#[allow(clippy::too_many_arguments)]
pub(in crate::committer) async fn handle_scheduled(
    ctx: &CommitterCtx,
    id: String,
    kind: String,
    txn: Transaction,
    cron: Option<String>,
    every_ms: Option<i64>,
    tz: Option<String>,
    due_at: i64,
    enqueuer: Option<crate::auth::EnqueuerIdentity>,
    enqueuer_token: Option<String>,
    admission_epoch: i64,
) -> Result<(), RtDbError> {
    // IMP-050: a machine-token-enqueued job (row `enqueuer_token`) kept
    // firing under its dead credential after `POST /admin/revoke-token`,
    // expiry, or a scope-narrowing PATCH — the interactive surface dies on
    // its next op (`authorize` re-queries per-op) but the job row was never
    // re-checked. Re-check the token LIVE here: revoked/deleted or expired
    // is a terminal error that stops recurrence (mark_error never
    // reschedules); a narrowed allowlist is the same terminal error when the
    // job's steps no longer fit the token's CURRENT tables — the
    // enqueue-time FM-28 gate re-run against live state.
    if let Some(token_id) = enqueuer_token.as_deref() {
        type LiveToken = (
            bool,
            Option<Vec<String>>,
            Option<sqlx::types::Json<par_rt_db_core::insert_values::InsertValues>>,
        );
        let live: Option<LiveToken> = sqlx::query_as(
            "SELECT (expires_at IS NULL OR expires_at > $2), tables, insert_values \
             FROM rtdb_auth.machine_tokens WHERE id = $1 AND NOT revoked",
        )
        .bind(token_id)
        .bind(now_ms())
        .fetch_optional(&ctx.pool)
        .await?;
        let refuse: Option<&'static str> = match live {
            // `None` = no un-revoked row: revoked or deleted.
            None => Some("enqueuer token revoked or deleted"),
            Some((false, ..)) => Some("enqueuer token expired"),
            Some((true, tables, insert_values)) => {
                let token_ctx = crate::auth::PrincipalCtx {
                    tables,
                    insert_values: insert_values.map(|rules| rules.0),
                    ..crate::auth::PrincipalCtx::bypass()
                };
                if crate::txn::authorize_txn_tables(&token_ctx, &txn).is_err() {
                    Some("enqueuer token scope narrowed; job tables no longer authorized")
                } else {
                    match crate::txn::authorize_deferred_inserts(
                        &token_ctx,
                        &ctx.pool,
                        &ctx.schemas,
                        &ctx.db,
                        &txn,
                    )
                    .await
                    {
                        Err(err) if err.code == crate::error::ErrorCode::Forbidden => {
                            Some("enqueuer token scope narrowed; job inserts no longer authorized")
                        }
                        other => other.map(|()| None)?,
                    }
                }
            }
        };
        if let Some(reason) = refuse {
            let _ = scheduler::mark_error(&ctx.pool, &ctx.db, &id, reason).await;
            return Ok(());
        }
    }
    // SEC-001: resolve the stored enqueuer to a fire-time principal. `None`
    // (system/machine enqueue) keeps the bypass exactly as before; `Some` is
    // re-authorized against the DATABASE gates only (anonymous opt-in / email
    // allowlist — deliberately NOT session liveness: a recurring job must
    // keep firing after its enqueuer logs out). A lapsed enqueuer is a
    // terminal error that also stops recurrence (mark_error never reschedules).
    let fire_ctx = match &enqueuer {
        None => PrincipalCtx::bypass(),
        Some(e) => match crate::auth::resolve_enqueuer(&ctx.pool, &ctx.db, e).await {
            Ok(p) => p,
            Err(err) => {
                let _ = scheduler::mark_error(
                    &ctx.pool,
                    &ctx.db,
                    &id,
                    &format!("enqueuer no longer authorized: {}", err.message),
                )
                .await;
                return Ok(());
            }
        },
    };
    let schema = match ctx.schemas.get(&ctx.pool, &ctx.db).await {
        Ok(schema) => schema,
        Err(err) => {
            let _ = scheduler::mark_error(&ctx.pool, &ctx.db, &id, "schema load failed").await;
            return Err(err);
        }
    };
    // ENH-011 / ARC-004: enforce per-db storage cap (best-effort stale-read,
    // kept current by the background warmer) before the scheduled write. A
    // scheduled job has no interactive principal; on rejection, mirror the
    // execute_txn-failure path below — record the quota metric, mark the job
    // row errored (so it surfaces in the scheduler admin UI), and return
    // `Ok(())` (the scheduler records the error rather than propagating —
    // fire-and-forget, no caller to surface it to). Uniform — no admin bypass.
    let storage_cap = ctx.hot.load().max_storage_bytes_per_db;
    if storage_cap > 0
        && let Err(e) = ctx.quotas.enforce(&ctx.pool, &ctx.db, storage_cap).await
    {
        ctx.metrics
            .record_quota_rejection(&ctx.db, crate::metrics::QuotaKind::Storage);
        let _ = scheduler::mark_error(&ctx.pool, &ctx.db, &id, &e.message).await;
        return Ok(());
    }
    // ENH-047: the audit and webhook side-writes run INSIDE the write's
    // transaction (the outbox guarantee), so this arm's tap skips them.
    let side = crate::txn::TxnSideWrites {
        source: "scheduled",
        audit: ctx.audit_log_enabled,
        webhooks: ctx.webhooks_enabled,
    };
    match crate::txn::execute_txn_with_side(
        &ctx.pool,
        &ctx.db,
        &schema,
        &txn,
        &fire_ctx,
        None,
        side,
        // ENH-048: system arm — no idem key, exempt from the freeze gate.
        crate::txn::MutatePreamble {
            admission_epoch: Some(admission_epoch),
            ..Default::default()
        },
    )
    .await
    {
        Ok(outcome) => {
            // Four-tap publication (fan_out → op-feed → [audit+webhook already
            // done in-transaction] → quota-refresh). System-enqueued jobs carry
            // no interactive principal (`owner = None`); a user-enqueued job
            // (SEC-001) publishes with the enqueuer's user id so the op-feed
            // attributes the writes correctly. `source = "scheduled"`
            // distinguishes from mutate/ttl/migrate in delivered payloads.
            publish_taps_skip_side_writes(
                ctx,
                &schema,
                &outcome.write_set,
                fire_ctx.user_id.as_deref(),
                "scheduled",
                true,
                true,
                side,
            )
            .await;
            let now = now_ms();
            let finalize = match kind.as_str() {
                "oneshot" => scheduler::finalize_one_shot_done(&ctx.pool, &ctx.db, &id).await,
                "cron" => match cron.as_deref() {
                    Some(expr) => match scheduler::next_fire(expr, now, tz.as_deref()) {
                        Ok(next) => {
                            let missed =
                                scheduler::missed_windows_cron(expr, due_at, now, tz.as_deref());
                            if missed > 0 {
                                ctx.metrics.record_scheduled_missed(missed as u64);
                            }
                            scheduler::finalize_recurring_next(
                                &ctx.pool, &ctx.db, &id, next, missed,
                            )
                            .await
                        }
                        Err(err) => {
                            scheduler::mark_error(&ctx.pool, &ctx.db, &id, &err.message).await
                        }
                    },
                    None => {
                        scheduler::mark_error(&ctx.pool, &ctx.db, &id, "cron job missing expr")
                            .await
                    }
                },
                // Interval re-arms from each actual fire time (cron parity:
                // windows missed during the fire's latency are skipped, not
                // backfilled).
                "interval" => match every_ms {
                    Some(ms) => {
                        let missed = scheduler::missed_windows_interval(due_at, now, ms);
                        if missed > 0 {
                            ctx.metrics.record_scheduled_missed(missed as u64);
                        }
                        scheduler::finalize_recurring_next(
                            &ctx.pool,
                            &ctx.db,
                            &id,
                            now + ms,
                            missed,
                        )
                        .await
                    }
                    None => {
                        scheduler::mark_error(
                            &ctx.pool,
                            &ctx.db,
                            &id,
                            "interval job missing everyMs",
                        )
                        .await
                    }
                },
                other => {
                    scheduler::mark_error(&ctx.pool, &ctx.db, &id, &format!("unknown kind {other}"))
                        .await
                }
            };
            if let Err(err) = finalize {
                tracing::error!(db = %ctx.db, %id, error = %err, "scheduled job finalize failed");
            }
        }
        Err(err) => {
            // Execution failed (precondition/step error). No retry (see spec):
            // one-shot records the error and stops; cron logs and reschedules.
            let msg = err.message.clone();
            match kind.as_str() {
                "cron" => match cron.as_deref() {
                    Some(expr) => match scheduler::next_fire(expr, now_ms(), tz.as_deref()) {
                        Ok(next) => {
                            let _ = scheduler::reschedule_recurring_error(
                                &ctx.pool, &ctx.db, &id, next, &msg,
                            )
                            .await;
                        }
                        Err(_) => {
                            let _ = scheduler::mark_error(&ctx.pool, &ctx.db, &id, &msg).await;
                        }
                    },
                    None => {
                        let _ = scheduler::mark_error(&ctx.pool, &ctx.db, &id, &msg).await;
                    }
                },
                "interval" => match every_ms {
                    Some(ms) => {
                        let _ = scheduler::reschedule_recurring_error(
                            &ctx.pool,
                            &ctx.db,
                            &id,
                            now_ms() + ms,
                            &msg,
                        )
                        .await;
                    }
                    None => {
                        let _ = scheduler::mark_error(&ctx.pool, &ctx.db, &id, &msg).await;
                    }
                },
                _ => {
                    let _ = scheduler::mark_error(&ctx.pool, &ctx.db, &id, &msg).await;
                }
            }
        }
    }
    Ok(())
}
