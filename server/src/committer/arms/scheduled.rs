//! The `RunScheduled` arm: the scheduler's claimed-job execution.

use crate::committer::*;

use super::mutate::txn_only_shrinks;
use super::recheck::{Refire, fence_refused, release_job, token_principal, write_claim};
use crate::error::ErrorCode;

/// Executes one claimed scheduled job through the normal write path and
/// finalizes its row. The write checks the claim inside its transaction, so a
/// job cancelled while queued does not run, and deletes a one-shot there. A
/// transient fault returns the row to `pending`; a finalize failure is retried
/// without firing again. Delivery stays at-least-once: a crash between a
/// recurring job's commit and its finalize fires it again.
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
    let timing = Timing {
        kind: &kind,
        cron: cron.as_deref(),
        tz: tz.as_deref(),
        every_ms,
        due_at,
    };
    // IMP-050: a machine-enqueued job is re-checked against the token's live
    // row. A refusal is terminal and stops recurrence (mark_error never
    // reschedules). The job then fires with the token's id and restrictions,
    // so work it schedules or cancels is held to them too.
    let token_ctx = match enqueuer_token.as_deref() {
        None => None,
        Some(token_id) => match token_principal(ctx, token_id, &txn).await {
            Ok(token_ctx) => Some(token_ctx),
            Err(Refire::Refused(reason)) => {
                fail(ctx, &id, reason).await;
                return Ok(());
            }
            Err(Refire::Unavailable(err)) => {
                defer(ctx, &id, &timing, &err).await;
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
            Err(err) if err.code != ErrorCode::Forbidden => {
                defer(ctx, &id, &timing, &err).await;
                return Ok(());
            }
            Err(err) => {
                let msg = format!("enqueuer no longer authorized: {}", err.message);
                fail(ctx, &id, msg).await;
                return Ok(());
            }
        },
    };
    let schema = match ctx.schemas.get(&ctx.pool, &ctx.db).await {
        Ok(schema) => schema,
        Err(err) if err.code == ErrorCode::NotFound => {
            fail(ctx, &id, "schema load failed".to_string()).await;
            return Err(err);
        }
        Err(err) => {
            defer(ctx, &id, &timing, &err).await;
            return Ok(());
        }
    };
    // ENH-011 / ARC-004: enforce per-db storage cap (best-effort stale-read,
    // kept current by the background warmer) before the scheduled write,
    // admitting what `handle_mutate` admits (RT-026). A refusal is a failed
    // fire: recorded in lastError, a recurring job keeps its schedule.
    // Uniform — no admin bypass.
    let storage_cap = ctx.hot.load().max_storage_bytes_per_db;
    if storage_cap > 0
        && !txn_only_shrinks(&txn)
        && let Err(e) = ctx.quotas.enforce(&ctx.pool, &ctx.db, storage_cap).await
    {
        if e.code != ErrorCode::QuotaExceeded {
            defer(ctx, &id, &timing, &e).await;
            return Ok(());
        }
        ctx.metrics
            .record_quota_rejection(&ctx.db, crate::metrics::QuotaKind::Storage);
        failed_fire(ctx, &id, &timing, e.message).await;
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
            claim: Some(crate::txn::JobClaim {
                id: &id,
                one_shot: kind == "oneshot",
            }),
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
            match kind.as_str() {
                // Deleted by the write itself.
                "oneshot" => {}
                "cron" => match cron.as_deref() {
                    Some(expr) => match scheduler::next_fire(expr, now, tz.as_deref()) {
                        Ok(next) => {
                            let missed =
                                scheduler::missed_windows_cron(expr, due_at, now, tz.as_deref());
                            advance(ctx, &id, next, missed).await;
                        }
                        Err(err) => fail(ctx, &id, err.message).await,
                    },
                    None => fail(ctx, &id, "cron job missing expr".to_string()).await,
                },
                // Interval re-arms from each actual fire time (cron parity:
                // windows missed during the fire's latency are skipped, not
                // backfilled).
                "interval" => match every_ms {
                    Some(ms) => {
                        let missed = scheduler::missed_windows_interval(due_at, now, ms);
                        advance(ctx, &id, now.saturating_add(ms), missed).await;
                    }
                    None => fail(ctx, &id, "interval job missing everyMs".to_string()).await,
                },
                other => fail(ctx, &id, format!("unknown kind {other}")).await,
            }
        }
        Err(err) if crate::txn::is_claim_gone(&err) => {
            tracing::debug!(db = %ctx.db, %id, "scheduled job cancelled before it ran");
        }
        Err(err) if crate::txn::is_unknown_commit(&err) => {
            publish_unknown_commit(ctx, &schema).await;
            defer(ctx, &id, &timing, &err).await;
        }
        Err(err) if fence_refused(ctx, &err, admission_epoch).await => release_job(ctx, &id).await,
        // A silent connection looks like a job too slow for the write bound,
        // so one expiry is retried and the next in a row is a failed fire.
        Err(err) if crate::txn::is_txn_timeout(&err) => {
            match scheduler::has_timed_out(&ctx.pool, &ctx.db, &id).await {
                Ok(true) => failed_fire(ctx, &id, &timing, err.message).await,
                Ok(false) => release(ctx, &id, &timing, &err, true).await,
                Err(read) => defer(ctx, &id, &timing, &read).await,
            }
        }
        Err(err) if err.code == ErrorCode::Overloaded => defer(ctx, &id, &timing, &err).await,
        // Execution failed (precondition/step error). No retry (see spec).
        Err(err) => failed_fire(ctx, &id, &timing, err.message).await,
    }
    Ok(())
}

/// When a claimed row fires.
struct Timing<'a> {
    kind: &'a str,
    cron: Option<&'a str>,
    tz: Option<&'a str>,
    every_ms: Option<i64>,
    due_at: i64,
}

impl Timing<'_> {
    /// Windows that passed between the claimed due time and `until_ms`.
    fn missed(&self, ctx: &CommitterCtx, until_ms: i64) -> i64 {
        let missed = scheduler::missed_windows(
            self.kind,
            self.cron,
            self.every_ms,
            self.tz,
            self.due_at,
            until_ms,
        );
        if missed > 0 {
            ctx.metrics.record_scheduled_missed(missed as u64);
        }
        missed
    }
}

/// Finalizes a fire that failed and is not retried: a recurring job goes to its
/// next window with `msg` as lastError, a one-shot stops in `error`.
async fn failed_fire(ctx: &CommitterCtx, id: &str, timing: &Timing<'_>, msg: String) {
    let now = now_ms();
    let next = match timing.kind {
        "cron" => timing
            .cron
            .and_then(|expr| scheduler::next_fire(expr, now, timing.tz).ok()),
        "interval" => timing.every_ms.map(|ms| now.saturating_add(ms)),
        _ => None,
    };
    match next {
        Some(next) => {
            let missed = timing.missed(ctx, now);
            write_claim(ctx, id, move |pool, db, id| {
                let msg = msg.clone();
                async move {
                    scheduler::reschedule_recurring_error(&pool, &db, &id, next, &msg, missed).await
                }
            })
            .await;
        }
        None => fail(ctx, id, msg).await,
    }
}

/// Stops a claimed job with `msg`.
async fn fail(ctx: &CommitterCtx, id: &str, msg: String) {
    write_claim(ctx, id, move |pool, db, id| {
        let msg = msg.clone();
        async move { scheduler::mark_error(&pool, &db, &id, &msg).await }
    })
    .await;
}

/// Re-arms a recurring job after a committed fire.
async fn advance(ctx: &CommitterCtx, id: &str, next: i64, missed: i64) {
    if missed > 0 {
        ctx.metrics.record_scheduled_missed(missed as u64);
    }
    write_claim(ctx, id, move |pool, db, id| async move {
        scheduler::finalize_recurring_next(&pool, &db, &id, next, missed).await
    })
    .await;
}

/// How long a job waits after a transient fault stopped its fire.
const RECHECK_RETRY_MS: i64 = 5_000;

/// Puts a claimed job back to `pending`: a transient fault must not strand it
/// as `running` or stop a recurring job.
async fn defer(ctx: &CommitterCtx, id: &str, timing: &Timing<'_>, err: &RtDbError) {
    release(ctx, id, timing, err, false).await;
}

/// [`defer`], counting the fire against the write bound when `timed_out`.
async fn release(
    ctx: &CommitterCtx,
    id: &str,
    timing: &Timing<'_>,
    err: &RtDbError,
    timed_out: bool,
) {
    tracing::warn!(db = %ctx.db, id, error = %err, "scheduled job deferred");
    let due_at = now_ms().saturating_add(RECHECK_RETRY_MS);
    let reason = err.message.clone();
    let missed = timing.missed(ctx, due_at);
    write_claim(ctx, id, move |pool, db, id| {
        let reason = reason.clone();
        async move {
            scheduler::defer_claimed(&pool, &db, &id, due_at, &reason, missed, timed_out).await
        }
    })
    .await;
}
