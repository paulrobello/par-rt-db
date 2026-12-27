//! The `RunWorkflowAdvance` arm: one step of a durable workflow.

use crate::committer::*;

use super::recheck::{Refire, fence_refused, release_claim, token_principal};
use super::workflow::failed_outcome;

/// What the advance loop does after a step handler returns.
enum Flow {
    /// The run is still `running` and the next step is due now.
    Continue,
    /// The run was parked, released to `pending`, finished, or failed.
    Return,
}

/// The per-advance state a txn step needs that is not part of the row: the
/// resolved schema, the fire-time principal, the admission epoch, and the
/// pending storage-quota rejection (consumed by the first txn attempt).
struct TxnRun<'a> {
    schema: &'a crate::schema::SchemaDef,
    fire_ctx: PrincipalCtx,
    admission_epoch: i64,
    quota_err: Option<RtDbError>,
}

/// `now + delay_ms` as a gate timestamp. A serde-accepted `u64` above
/// `i64::MAX` would wrap negative on the cast and make the gate instantly
/// due, so the delay is clamped first and the sum saturates.
fn next_gate(now: i64, delay_ms: u64) -> i64 {
    now.saturating_add(delay_ms.min(i64::MAX as u64) as i64)
}

/// Advance a claimed workflow run (FM-29). Executes the current step's txn
/// under the same principal rules as `handle_scheduled`, publishes through the tap sites with `source = "workflow"`, and loops
/// while the next gate is already due. awaitSignal steps take a side-table
/// branch instead — park / consume-signal / timeout — writing no documents
/// and firing no taps. Claim discipline: the row stays
/// `running` for the whole loop (the scheduler only claims `pending` rows),
/// so a no-sleep chain completes in one turn, bounded by the spec's step
/// count (≤ `workflows::MAX_WORKFLOW_STEPS` at submit). At-least-once per
/// step: a crash after `execute_txn` commits but before the bookkeeping
/// write re-executes that step on resume (`workflows::reset_running`).
pub(in crate::committer) async fn handle_workflow_advance(
    ctx: &CommitterCtx,
    mut row: crate::workflows::WorkflowRow,
    admission_epoch: i64,
) -> Result<(), RtDbError> {
    // SEC-001: resolve the stored enqueuer to a fire-time principal. `None`
    // (system/machine start) starts as the bypass, which a machine-started
    // run narrows to its token before each step; `Some` is
    // re-authorized against the DATABASE gates only (anonymous opt-in / email
    // allowlist — deliberately NOT session liveness: a run must keep
    // advancing after its enqueuer logs out). A lapsed enqueuer fails the
    // first txn step (execute_txn surfaces the Forbidden error, which the
    // step retry/terminal machinery below treats like any other step
    // failure). The per-row ownerField scoping of every step comes from
    // `fire_ctx.user_id` inside execute_txn — no new enforcement code.
    let fire_ctx = match &row.enqueuer {
        None => PrincipalCtx::bypass(),
        Some(e) => match crate::auth::resolve_enqueuer(&ctx.pool, &ctx.db, e).await {
            Ok(p) => p,
            Err(err) if err.code != crate::error::ErrorCode::Forbidden => {
                defer(ctx, &row, &err).await;
                return Ok(());
            }
            Err(err) => {
                let outcome = failed_outcome(&row, &err.message);
                let msg = format!("enqueuer no longer authorized: {}", err.message);
                crate::workflows::mark_failed(&ctx.pool, &ctx.db, &row.id, &outcome, &msg).await?;
                return Ok(());
            }
        },
    };
    let schema = match ctx.schemas.get(&ctx.pool, &ctx.db).await {
        Ok(schema) => schema,
        Err(err) => {
            let outcome = failed_outcome(&row, "schema load failed");
            // mark_failed logs internally on its own write failure; this
            // discard is intentional — `err` (the schema-load failure) is
            // already returned below and is the one that matters to the caller.
            let _ = crate::workflows::mark_failed(
                &ctx.pool,
                &ctx.db,
                &row.id,
                &outcome,
                "schema load failed",
            )
            .await;
            return Err(err);
        }
    };
    // ENH-011/ARC-004 storage cap — checked once at entry, like the other
    // arms. Unlike `handle_scheduled`'s terminal `mark_error`, a quota
    // rejection counts as a retryable step failure: raising the cap
    // mid-retry lets the run recover.
    let storage_cap = ctx.hot.load().max_storage_bytes_per_db;
    let mut quota_err: Option<RtDbError> = None;
    if storage_cap > 0
        && let Err(e) = ctx.quotas.enforce(&ctx.pool, &ctx.db, storage_cap).await
    {
        quota_err = Some(e);
    }
    let mut run = TxnRun {
        schema: &schema,
        fire_ctx,
        admission_epoch,
        quota_err,
    };
    loop {
        // Cancel/terminal check at each step boundary (spec §Semantics): a
        // row cancelled or deleted out from under a running advance stops it.
        match crate::workflows::status_of(&ctx.pool, &ctx.db, &row.id).await {
            Ok(Some(crate::protocol::WorkflowStatus::Running)) => {}
            Ok(Some(_)) | Ok(None) => return Ok(()),
            Err(err) => {
                defer(ctx, &row, &err).await;
                return Ok(());
            }
        }
        let Some(step) = row.spec.steps.get(row.current_step as usize) else {
            // Defensive: `current_step` past the last index means a corrupt
            // row (submit-time validation and the state machine keep it in
            // range). Mark failed rather than panic the committer task.
            let outcome = failed_outcome(&row, "step index out of range");
            let msg = "workflow current_step out of range";
            crate::workflows::mark_failed(&ctx.pool, &ctx.db, &row.id, &outcome, msg).await?;
            return Ok(());
        };
        // A machine-started run is re-checked against the token's live row
        // before every step, and the step fires under its restrictions.
        if let Some(token_id) = row.enqueuer_token.as_deref() {
            let txn = step
                .txn
                .clone()
                .unwrap_or(Transaction { steps: Vec::new() });
            match token_principal(ctx, token_id, &txn).await {
                Ok(token_ctx) => run.fire_ctx = token_ctx,
                Err(Refire::Refused(reason)) => {
                    let outcome = failed_outcome(&row, &reason);
                    crate::workflows::mark_failed(&ctx.pool, &ctx.db, &row.id, &outcome, &reason)
                        .await?;
                    return Ok(());
                }
                Err(Refire::Unavailable(err)) => {
                    defer(ctx, &row, &err).await;
                    return Ok(());
                }
            }
        }
        let retry = step.retry.unwrap_or_default();
        // Owned, so the handlers can mutate `row` while using it.
        let await_signal = step.await_signal.clone();
        let flow = match await_signal {
            Some(sig) => advance_signal_step(ctx, &mut row, &sig, retry).await?,
            None => advance_txn_step(ctx, &mut row, retry, &mut run).await?,
        };
        if let Flow::Return = flow {
            return Ok(());
        }
    }
}

/// How long a run waits after its pre-step check could not run.
const RECHECK_RETRY_MS: u64 = 5_000;

/// Releases a claimed run to `pending`: a transient fault must not fail it or
/// strand it as `running`.
async fn defer(ctx: &CommitterCtx, row: &crate::workflows::WorkflowRow, err: &RtDbError) {
    tracing::warn!(db = %ctx.db, id = %row.id, error = %err, "workflow pre-step check failed");
    let gate = next_gate(now_ms(), RECHECK_RETRY_MS);
    let (pool, db, run) = (ctx.pool.clone(), ctx.db.clone(), row.id.clone());
    release_claim(ctx.db.clone(), row.id.clone(), move || {
        let (pool, db, run) = (pool.clone(), db.clone(), run.clone());
        async move { crate::workflows::set_pending(&pool, &db, &run, gate).await }
    })
    .await;
}

/// The outcome record for the current step succeeding, carrying the delivered
/// signal payload on an awaitSignal step.
fn success_record(
    row: &crate::workflows::WorkflowRow,
    now: i64,
    signal: Option<serde_json::Value>,
) -> crate::protocol::StepOutcome {
    crate::protocol::StepOutcome {
        step_index: row.current_step,
        status: crate::protocol::OutcomeStatus::Success,
        attempts: row.attempts + 1,
        at: now,
        error: None,
        signal,
    }
}

/// The outcome record for the current step exhausting its attempts.
fn failure_record(
    row: &crate::workflows::WorkflowRow,
    now: i64,
    error: String,
) -> crate::protocol::StepOutcome {
    crate::protocol::StepOutcome {
        step_index: row.current_step,
        status: crate::protocol::OutcomeStatus::Failed,
        attempts: row.attempts,
        at: now,
        error: Some(error),
        signal: None,
    }
}

/// After a step's success was recorded and `row` moved to the next step:
/// release the run to `pending` when that step is gated into the future,
/// otherwise keep looping in this turn.
async fn release_or_continue(
    ctx: &CommitterCtx,
    row: &crate::workflows::WorkflowRow,
    now: i64,
) -> Result<Flow, RtDbError> {
    let next = &row.spec.steps[row.current_step as usize];
    let gate = next_gate(now, next.sleep_before_ms.unwrap_or(0));
    if gate > now_ms() {
        crate::workflows::set_pending(&ctx.pool, &ctx.db, &row.id, gate).await?;
        return Ok(Flow::Return);
    }
    Ok(Flow::Continue)
}

/// One awaitSignal step: side-table only — no document writes, no taps
/// (spec §Server design). The wake discriminator is the claimed row itself:
/// `signal_payload` set = delivered, else `waited_since` NULL = first arrival,
/// set = gate expired.
async fn advance_signal_step(
    ctx: &CommitterCtx,
    row: &mut crate::workflows::WorkflowRow,
    sig: &crate::protocol::AwaitSignalSpec,
    retry: crate::protocol::StepRetry,
) -> Result<Flow, RtDbError> {
    let now = now_ms();
    if let Some(payload) = row.signal_payload.take() {
        ctx.metrics
            .record_workflow_step(crate::metrics::WorkflowStepOutcome::Success);
        let finished = row.current_step as usize + 1 >= row.spec.steps.len();
        let record = success_record(row, now, Some(payload));
        if finished {
            crate::workflows::finalize_success(&ctx.pool, &ctx.db, &row.id, &record).await?;
            return Ok(Flow::Return);
        }
        crate::workflows::record_signal_success(
            &ctx.pool,
            &ctx.db,
            &row.id,
            row.current_step + 1,
            &record,
        )
        .await?;
        row.current_step += 1;
        row.attempts = 0;
        row.waited_since = None;
        row.wait_name = None;
        return release_or_continue(ctx, row, now).await;
    }
    // An omitted timeoutMs is never due — cancel is the only escape.
    let timeout_gate = match sig.timeout_ms {
        Some(ms) => next_gate(now, ms),
        None => i64::MAX,
    };
    if row.waited_since.is_none() {
        // First arrival (or crash-recovered boundary): park.
        crate::workflows::park_waiting(
            &ctx.pool,
            &ctx.db,
            &row.id,
            row.attempts,
            &sig.name,
            timeout_gate,
        )
        .await?;
        return Ok(Flow::Return);
    }
    // The row parked and its gate expired: a timed-out attempt. A
    // retry waits the FULL timeoutMs again — never backoff.
    row.attempts += 1;
    if row.attempts < retry.max_attempts {
        crate::workflows::park_waiting(
            &ctx.pool,
            &ctx.db,
            &row.id,
            row.attempts,
            &sig.name,
            timeout_gate,
        )
        .await?;
        ctx.metrics
            .record_workflow_step(crate::metrics::WorkflowStepOutcome::Retry);
        return Ok(Flow::Return);
    }
    let error = format!("awaitSignal '{}' timed out", sig.name);
    let record = failure_record(row, now, error.clone());
    crate::workflows::mark_failed(&ctx.pool, &ctx.db, &row.id, &record, &error).await?;
    ctx.metrics
        .record_workflow_step(crate::metrics::WorkflowStepOutcome::Fail);
    Ok(Flow::Return)
}

/// One txn step: execute it, publish the taps, and either advance, retry with
/// backoff, or fail the run. The `execute_txn_with_side` call stays in this
/// arm, which keeps every workflow write inside the committer's turn.
async fn advance_txn_step(
    ctx: &CommitterCtx,
    row: &mut crate::workflows::WorkflowRow,
    retry: crate::protocol::StepRetry,
    run: &mut TxnRun<'_>,
) -> Result<Flow, RtDbError> {
    // ENH-047: the audit and webhook side-writes run INSIDE the write's
    // transaction (the outbox guarantee), so this arm's tap skips them.
    let side = crate::txn::TxnSideWrites {
        source: "workflow",
        audit: ctx.audit_log_enabled,
        webhooks: ctx.webhooks_enabled,
    };
    // Every step carries exactly one of txn/awaitSignal (submit-time
    // `validate_spec`); the caller handled the latter. A txn-less step here
    // is a corrupt row — mark failed rather than panic the committer task,
    // mirroring the out-of-range guard in the caller.
    let Some(txn) = row
        .spec
        .steps
        .get(row.current_step as usize)
        .and_then(|step| step.txn.as_ref())
    else {
        let outcome = failed_outcome(row, "step has neither txn nor awaitSignal");
        crate::workflows::mark_failed(
            &ctx.pool,
            &ctx.db,
            &row.id,
            &outcome,
            "workflow step missing txn",
        )
        .await?;
        return Ok(Flow::Return);
    };
    let exec = match run.quota_err.take() {
        Some(e) => Err(e),
        None => {
            crate::txn::execute_txn_with_side(
                &ctx.pool,
                &ctx.db,
                run.schema,
                txn,
                &run.fire_ctx,
                None,
                side,
                // ENH-048: system arm — no idem key, exempt from the freeze gate.
                crate::txn::MutatePreamble {
                    admission_epoch: Some(run.admission_epoch),
                    ..Default::default()
                },
            )
            .await
        }
    };
    match exec {
        Ok(outcome) => {
            // Four-tap publication (fan_out → op-feed → [audit+webhook
            // already done in-transaction] → quota-refresh). System-started
            // runs advance as the system principal (`owner = None`); a
            // user-started run (SEC-001) publishes with the enqueuer's user
            // id so the op-feed attributes the writes correctly.
            // `source = "workflow"` distinguishes them from
            // scheduled/ttl/migrate in delivered payloads.
            publish_taps_skip_side_writes(
                ctx,
                run.schema,
                &outcome.write_set,
                run.fire_ctx.user_id.as_deref(),
                "workflow",
                true,
                true,
                side,
            )
            .await;
            ctx.metrics
                .record_workflow_step(crate::metrics::WorkflowStepOutcome::Success);
            let now = now_ms();
            let finished = row.current_step as usize + 1 >= row.spec.steps.len();
            let record = success_record(row, now, None);
            if finished {
                crate::workflows::finalize_success(&ctx.pool, &ctx.db, &row.id, &record).await?;
                return Ok(Flow::Return);
            }
            // Write the boundary while staying `running` (the scheduler
            // only claims `pending` rows), then compute the next gate:
            // due now → keep looping; future → release to `pending`.
            crate::workflows::record_step_success(
                &ctx.pool,
                &ctx.db,
                &row.id,
                row.current_step + 1,
                &record,
            )
            .await?;
            row.current_step += 1;
            row.attempts = 0;
            release_or_continue(ctx, row, now).await
        }
        Err(err) if fence_refused(ctx, &err, run.admission_epoch).await => {
            let (pool, db, id) = (ctx.pool.clone(), ctx.db.clone(), row.id.clone());
            release_claim(ctx.db.clone(), row.id.clone(), move || {
                let (pool, db, id) = (pool.clone(), db.clone(), id.clone());
                async move { crate::workflows::release_claimed(&pool, &db, &id).await }
            })
            .await;
            Ok(Flow::Return)
        }
        Err(err) => {
            let now = now_ms();
            row.attempts += 1;
            if row.attempts < retry.max_attempts {
                let backoff = crate::workflows::backoff_ms(&retry, row.attempts);
                crate::workflows::schedule_retry(
                    &ctx.pool,
                    &ctx.db,
                    &row.id,
                    row.attempts,
                    next_gate(now, backoff),
                )
                .await?;
                ctx.metrics
                    .record_workflow_step(crate::metrics::WorkflowStepOutcome::Retry);
                return Ok(Flow::Return);
            }
            let record = failure_record(row, now, err.message.clone());
            crate::workflows::mark_failed(&ctx.pool, &ctx.db, &row.id, &record, &err.message)
                .await?;
            ctx.metrics
                .record_workflow_step(crate::metrics::WorkflowStepOutcome::Fail);
            Ok(Flow::Return)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::next_gate;

    #[test]
    fn next_gate_adds_the_delay() {
        assert_eq!(next_gate(1_000, 0), 1_000);
        assert_eq!(next_gate(1_000, 250), 1_250);
    }

    #[test]
    fn next_gate_clamps_a_delay_above_i64_max_instead_of_wrapping_negative() {
        assert_eq!(next_gate(1_000, u64::MAX), i64::MAX);
        assert_eq!(next_gate(0, i64::MAX as u64 + 1), i64::MAX);
    }

    #[test]
    fn next_gate_saturates_at_i64_max() {
        assert_eq!(next_gate(i64::MAX, 5), i64::MAX);
        assert_eq!(next_gate(i64::MAX - 1, 5), i64::MAX);
    }
}
