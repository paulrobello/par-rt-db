//! The `RunScheduled` arm: the scheduler's claimed-job execution.

use crate::committer::*;

use super::recheck::{Refire, fence_refused, release_claim, token_principal};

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
    // IMP-050: a machine-enqueued job is re-checked against the token's live
    // row. A refusal is terminal and stops recurrence (mark_error never
    // reschedules). The job then fires with the token's id and restrictions,
    // so work it schedules or cancels is held to them too.
    let token_ctx = match enqueuer_token.as_deref() {
        None => None,
        Some(token_id) => match token_principal(ctx, token_id, &txn).await {
            Ok(token_ctx) => Some(token_ctx),
            Err(Refire::Refused(reason)) => {
                let _ = scheduler::mark_error(&ctx.pool, &ctx.db, &id, &reason).await;
                return Ok(());
            }
            Err(Refire::Unavailable(err)) => {
                defer(ctx, &id, &err).await;
                return Ok(());
            }
        },
    };
    // SEC-001: resolve the stored enqueuer to a fire-time principal. `None`
    // (system/admin/machine enqueue) has no user identity; `Some` is
    // re-authorized against the DATABASE gates only (anonymous opt-in / email
    // allowlist — deliberately NOT session liveness: a recurring job must
    // keep firing after its enqueuer logs out). A lapsed enqueuer is a
    // terminal error that also stops recurrence (mark_error never reschedules).
    let fire_ctx = match &enqueuer {
        None => token_ctx.unwrap_or_else(PrincipalCtx::bypass),
        Some(e) => match crate::auth::resolve_enqueuer(&ctx.pool, &ctx.db, e).await {
            Ok(p) => p,
            Err(err) if err.code != crate::error::ErrorCode::Forbidden => {
                defer(ctx, &id, &err).await;
                return Ok(());
            }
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
        Err(err) if fence_refused(ctx, &err, admission_epoch).await => {
            let (pool, db, job) = (ctx.pool.clone(), ctx.db.clone(), id.clone());
            release_claim(ctx.db.clone(), id.clone(), move || {
                let (pool, db, job) = (pool.clone(), db.clone(), job.clone());
                async move { scheduler::release_claimed(&pool, &db, &job).await }
            })
            .await;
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

/// How long a job waits after its pre-fire check could not run.
const RECHECK_RETRY_MS: i64 = 5_000;

/// Puts a claimed job back to `pending`: a transient fault must not strand it
/// as `running` or stop a recurring job.
async fn defer(ctx: &CommitterCtx, id: &str, err: &RtDbError) {
    tracing::warn!(db = %ctx.db, id, error = %err, "scheduled job pre-fire check failed");
    let due_at = now_ms().saturating_add(RECHECK_RETRY_MS);
    let (pool, db, job) = (ctx.pool.clone(), ctx.db.clone(), id.to_string());
    release_claim(ctx.db.clone(), id.to_string(), move || {
        let (pool, db, job) = (pool.clone(), db.clone(), job.clone());
        async move { scheduler::defer_claimed(&pool, &db, &job, due_at).await }
    })
    .await;
}
