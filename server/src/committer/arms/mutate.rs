//! The `Mutate` arm: the client-facing transaction path.

use crate::committer::*;

pub(in crate::committer) async fn handle_mutate(
    ctx: &CommitterCtx,
    idempotency_key: Option<String>,
    txn: Transaction,
    principal_ctx: PrincipalCtx,
    admission_epoch: Option<i64>,
) -> Result<TxnOutcome, RtDbError> {
    // The op-feed / audit / webhook tap sites carry the caller's uid as the
    // write's `principal` — same value the pre-Task-5 `owner` carried.
    let owner = principal_ctx.user_id.as_deref();
    // An empty string is not a meaningful key (it would be one shared dedup
    // slot for the whole db) — treat it the same as no key at all.
    let idempotency_key = idempotency_key.filter(|key| !key.is_empty());
    if let Some(key) = idempotency_key.as_deref() {
        crate::txn::validate_idempotency_key(key)?;
    }
    let caller_key = idempotency_key.clone();
    if principal_ctx.host_capability.is_some() {
        crate::txn::authorize_txn_tables(&principal_ctx, &txn)?;
    }
    // Encode EVERY caller class, not just hosts: arbitrary legacy keys cannot
    // address the host tuple. The cache is transient (default TTL five minutes).
    // Upgrade all replicas together; old raw cache keys are not retry identities.
    // IMP-004: the namespace is the STABLE principal identity — the machine
    // token's id (or a user's uid), never the `tables` allowlist. An in-place
    // scope update (PATCH /admin/token/{id}) must not shift a key's identity,
    // or a keyed retry after the patch would re-execute instead of replaying.
    let idempotency_key = idempotency_key.map(|key| {
        serde_json::json!([
            principal_ctx.host_capability,
            principal_ctx
                .token_id
                .clone()
                .or(principal_ctx.user_id.clone()),
            key
        ])
        .to_string()
    });

    // Per-database read-only freeze: after the idempotency replay (a retry of
    // an already-committed write returns its cached result, not an error) and
    // before any work. Principal-agnostic — the freeze covers machine tokens,
    // OAuth users, admin direct mutate, and the forwarded-owner path alike, on
    // every transport. System arms (scheduled fires, workflow advances, TTL
    // reaping) and admin schema ops bypass this gate by construction: they
    // never enter the Mutate arm.
    //
    // ENH-048: the freeze flag and the idempotency lookup are no longer
    // separate pre-transaction round trips — `execute_txn_with_side`'s
    // combined preamble statement (below) reads both inside the write
    // transaction, in the documented order (replay wins over the freeze).
    let schema = ctx.schemas.get(&ctx.pool, &ctx.db).await?;
    // ENH-011 / ARC-004: enforce per-db storage cap before the first write.
    // Uniform — no admin bypass — `enforce(cap=0)` is a no-op, so an unset cap
    // is the fast path. `enforce` is a cheap stale-read on the hot path (no
    // `pg_total_relation_size` scan in the serialized turn); a per-db background
    // warmer (`run_quota_warmer`) plus this path's post-commit refresh keep the
    // reading current, and the only inline measure is a one-time cold start.
    // RT-026: the cap gates growth. A txn that cannot grow the db (only
    // deletes and read-only preconditions) is admitted even over cap —
    // refusing it blocked the very write that frees space, leaving an over-cap
    // app no per-row way back under it.
    let storage_cap = ctx.hot.load().max_storage_bytes_per_db;
    if storage_cap > 0
        && !txn_only_shrinks(&txn)
        && let Err(e) = ctx.quotas.enforce(&ctx.pool, &ctx.db, storage_cap).await
    {
        // A retry of a write that committed still replays. Looked up only
        // here, so an admitted write keeps its single round trip.
        if let Some(key) = idempotency_key.as_deref() {
            let payload_hash = crate::txn::idempotency_payload_hash(&txn)?;
            match mutation_log::check(&ctx.pool, &ctx.db, key, &payload_hash).await? {
                mutation_log::IdemLookup::Hit(results) => {
                    return Ok(TxnOutcome {
                        results,
                        write_set: WriteSet::default(),
                    });
                }
                mutation_log::IdemLookup::Mismatch => {
                    return Err(crate::txn::idempotency_mismatch_error(
                        caller_key.as_deref(),
                    ));
                }
                mutation_log::IdemLookup::Absent => {}
            }
        }
        ctx.metrics
            .record_quota_rejection(&ctx.db, crate::metrics::QuotaKind::Storage);
        return Err(e);
    }
    // ARC-003: the dedup row is written inside execute_txn's transaction
    // (atomic with the write it guards), so this arm no longer fills the cache
    // post-commit. The TTL is read live from hot config so a
    // `PATCH /admin/config` to `idempotencyTtlMs` takes effect on the next
    // mutate, no restart. ENH-048: the key also drives the in-transaction
    // preamble (cache lookup + freeze read on the first statement).
    let idem = idempotency_key
        .as_deref()
        .map(|key| (key, ctx.hot.load().idempotency_ttl_ms));
    let preamble = crate::txn::MutatePreamble {
        idem_key: idempotency_key.as_deref(),
        check_freeze: true,
        check_quiesce: true,
        admission_epoch,
        claim: None,
        guest: guest_session(&principal_ctx),
    };
    // ENH-047: the audit and webhook side-writes run INSIDE execute_txn's
    // transaction (the outbox guarantee), so this arm's tap skips them.
    let side = crate::txn::TxnSideWrites {
        source: "mutate",
        audit: ctx.audit_log_enabled,
        webhooks: ctx.webhooks_enabled,
    };
    let outcome = match crate::txn::execute_txn_with_side(
        &ctx.pool,
        &ctx.db,
        &schema,
        &txn,
        &principal_ctx,
        idem,
        side,
        preamble,
    )
    .await
    {
        Ok(outcome) => outcome,
        Err(err) if crate::txn::is_idempotency_replay(&err) => {
            // A previous execution already committed under this key (its
            // dedup row raced ours inside the serialized turn). Replay the
            // stored result with an empty write set — no second fan-out.
            // IMP-004: the race replay also honors the fingerprint — the
            // raced twin was by construction the same forwarded payload,
            // but a mismatching row answers IDEMPOTENCY_MISMATCH instead
            // of the wrong mutation's result.
            let key = idempotency_key.as_deref().unwrap_or_default();
            let payload_hash = crate::txn::idempotency_payload_hash(&txn)?;
            match mutation_log::check(&ctx.pool, &ctx.db, key, &payload_hash).await? {
                mutation_log::IdemLookup::Hit(results) => {
                    return Ok(TxnOutcome {
                        results,
                        write_set: WriteSet::default(),
                    });
                }
                mutation_log::IdemLookup::Mismatch => {
                    return Err(crate::txn::idempotency_mismatch_error(
                        caller_key.as_deref(),
                    ));
                }
                mutation_log::IdemLookup::Absent => {
                    tracing::error!(
                        db = %ctx.db,
                        key,
                        "idempotency replay flagged but no cached result found"
                    );
                    return Err(RtDbError::internal("failed to read cached mutation result"));
                }
            }
        }
        Err(err) if err.code == crate::error::ErrorCode::IdempotencyMismatch => {
            return Err(crate::txn::idempotency_mismatch_error(
                caller_key.as_deref(),
            ));
        }
        Err(err) => {
            if crate::txn::is_unknown_commit(&err) {
                publish_unknown_commit(ctx, &schema).await;
            }
            return Err(err);
        }
    };
    // Four-tap publication (fan_out → op-feed → [audit+webhook already done
    // in-transaction] → quota-refresh).
    // `owner = principal_ctx.user_id` carries the interactive uid into the
    // op-feed payload; `source = "mutate"` distinguishes the interactive tap
    // from scheduled/ttl/migrate. Audit and webhook were written on the open
    // transaction inside `execute_txn_with_side` (ENH-047), so the post-commit
    // tap runs only the in-memory/NOTIFY work.
    publish_taps_skip_side_writes(
        ctx,
        &schema,
        &outcome.write_set,
        owner,
        "mutate",
        true,
        true,
        side,
    )
    .await;

    Ok(outcome)
}

/// The session to re-check inside the write transaction; only an anonymous
/// user's can move to another user.
fn guest_session(ctx: &PrincipalCtx) -> Option<crate::txn::GuestSession<'_>> {
    ctx.enqueuer.as_ref().filter(|e| e.anonymous)?;
    Some(crate::txn::GuestSession {
        session_hash: ctx.session_hash.as_deref()?,
        user_id: ctx.user_id.as_deref()?,
    })
}

/// Whether `txn` can only free storage or leave it untouched: every step is a
/// document delete or a read-only precondition. Anything else counts as
/// growth, so a step kind added later is gated until it is classified here.
/// Schedule and workflow steps are gated on purpose: a job enqueued on an
/// over-cap db would fail at fire time, away from the caller that submitted it.
pub(super) fn txn_only_shrinks(txn: &Transaction) -> bool {
    txn.steps.iter().all(|step| {
        matches!(
            step,
            crate::txn::Step::Delete { .. }
                | crate::txn::Step::DeleteByQuery { .. }
                | crate::txn::Step::ExpectVersion { .. }
                | crate::txn::Step::ExpectFields { .. }
                | crate::txn::Step::ExpectBefore { .. }
                | crate::txn::Step::ExpectAbsent { .. }
                | crate::txn::Step::ExpectNoMatch { .. }
        )
    })
}
