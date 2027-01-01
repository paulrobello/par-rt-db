//! The `Subscribe` arm. Not a write: it registers a subscription and sends the
//! initial query result, inside the committer turn so it cannot interleave
//! with a write.

use crate::committer::*;
use crate::schema::SchemaDefExt;
use crate::ws::Outbound;
use std::sync::Arc;

pub(in crate::committer) async fn handle_subscribe(
    ctx: &CommitterCtx,
    conn: ConnId,
    query_id: String,
    query: Query,
    tx: Arc<Outbound>,
    principal_ctx: PrincipalCtx,
) -> Result<(), RtDbError> {
    // ENH-011: enforce the per-db concurrent-subscription cap (RTDB_MAX_SUBS_PER_DB,
    // hot-reloadable). Uniform — no admin bypass — because `PrincipalCtx` cannot
    // distinguish an admin from a machine token at the committer (both arrive as
    // `PrincipalCtx::bypass()`, `user_id == None`); the db-level gate has already
    // authorized the connection. Checked before anything else in this arm so a
    // rejected subscribe neither runs the initial query nor ships its result —
    // the cap must bound the cost a rejected subscribe can incur, and the client
    // must not see a `QueryUpdate` for a query that was then refused (RT-024).
    // `count_for_db` is approximate (a concurrent unsubscribe can drop the
    // count), which is acceptable — the cap is a guard rail, not an exact
    // budget, and a near-concurrent subscribe still lands within
    // `cap + (concurrent subscribers)` of the limit.
    let sub_cap = ctx.hot.load().max_subs_per_db;
    if sub_cap > 0 {
        // RT-121: a re-subscribe of a `query_id` this connection already holds
        // replaces the subscription in place (`register` overwrites the map
        // key), so it adds nothing to the count and must be admitted at the
        // cap — the pre-fix behavior refused it QUOTA_EXCEEDED exactly when a
        // db was full, while the old subscription kept pushing, leaving the
        // client with an error for a subscription that was still live.
        let replacing = ctx.subs.holds(&ctx.db, conn, &query_id).await;
        let local = ctx.subs.count_for_db(&ctx.db).await;
        // RT-125: under RTDB_MULTI_INSTANCE the cap is db-global. Subscriptions
        // register on whichever replica holds the socket and are never
        // aggregated, so each replica publishes its local count into the
        // shared `rtdb.sub_registry` table (also heartbeat-refreshed by the
        // per-db quota warmer) and every check sums the other instances'
        // fresh rows. The publish runs before the check so a replica pinned at
        // the cap — every further subscribe refused, so never reaching the
        // post-register publish — still refreshes its row's heartbeat instead
        // of aging out of other replicas' sums. A registry read failure fails
        // open (0) with a warning: the cap stays a guard rail, and a replica
        // whose registry reads fail is one whose Postgres is failing anyway.
        let others = if ctx.multi_instance {
            let _ = ctx
                .quotas
                .sub_registry()
                .publish(&ctx.read_pool, &ctx.instance_id, &ctx.db, local)
                .await;
            ctx.quotas
                .sub_registry()
                .others_count(&ctx.read_pool, &ctx.instance_id, &ctx.db)
                .await
                .unwrap_or_else(|e| {
                    tracing::warn!(db = %ctx.db, error = %e, "subscribe: registry read failed, failing open");
                    0i64
                }) as usize
        } else {
            0
        };
        if !replacing && local + 1 + others > sub_cap {
            ctx.metrics
                .record_quota_rejection(&ctx.db, crate::metrics::QuotaKind::Subs);
            return Err(RtDbError::quota_exceeded(format!(
                "db '{}' has {} active subscription(s), limit is {sub_cap}",
                ctx.db,
                local + others
            )));
        }
    }

    // On a non-owner replica a write set can arrive between the query below
    // and `register`; the counters tell.
    let seen = ctx.subs.invalidations(&ctx.db);
    let schema = ctx.schemas.get(&ctx.pool, &ctx.db).await?;
    let result = execute_query(&ctx.pool, &ctx.db, &schema, &query, &principal_ctx, false).await?;
    let last = diff_canonical(&result, &query);
    // Mirror `subs::fan_out`: a serialization failure is logged and surfaced
    // as an internal error so the subscriber sees an explicit error rather
    // than a silently-pushed `{"result": null}` (QA-004). In practice
    // `QueryResult` has only serializable leaves, so this never fires today —
    // but the failure shape is no longer silent.
    let value = serde_json::to_value(&result).map_err(|err| {
        tracing::error!(error = %err, db = %ctx.db, "failed to serialize initial query result");
        RtDbError::internal("failed to serialize initial query result")
    })?;

    ctx.subs
        .authorize_host_push(&ctx.pool, &ctx.db, conn, &principal_ctx)
        .await?;
    let initial = ServerMessage::QueryUpdate {
        query_id: query_id.clone(),
        result: value,
    };
    let Some(text) = crate::ws::serialize(&initial) else {
        return Err(RtDbError::internal(
            "failed to serialize initial query result",
        ));
    };
    // The connection's live results must fit its outbound cap, or the first
    // fan-out that pushes them all drops a reader that is keeping up, and
    // every connection's together must fit the server's budget (r4-transport-01).
    // Refused here, before anything is sent or registered, so the client
    // learns the limit from this subscribe and its other subscriptions are
    // untouched.
    let live = ctx
        .subs
        .reserve_live(&ctx.db, conn, &query_id, &tx, text.len())
        .await?;
    // A re-subscribed query id: end the old query before the new result is
    // queued. This waits out a running pass, so none of its pushes can follow.
    ctx.subs.remove(&ctx.db, conn, &query_id).await;
    if !tx.send_text(text) {
        tracing::debug!(
            db = %ctx.db,
            query_id,
            "subscribe: connection already gone, not registering"
        );
        return Ok(());
    }

    // Resolve the table def so `register` can derive a fine-grained ReadSet —
    // `Indexed` (count / collect / unique on an eq-prefix window) or `Ordered`
    // (take / first / paginate, whose top-N boundary is seeded from `result`).
    // `execute_query` above already resolved the same table successfully, so
    // this lookup won't miss in practice; propagating its error (rather than
    // falling back to `Table`) matches today's behavior — a subscription whose
    // table has vanished between execute and register is already a transient
    // error path.
    let table_def = schema.table(&query.table)?;

    #[cfg(any(test, feature = "test-support"))]
    ctx.subs.register_pause_point().await;

    ctx.subs
        .register(
            &ctx.db,
            conn,
            query_id.clone(),
            query,
            tx,
            last,
            principal_ctx,
            table_def,
            &result,
            live,
        )
        .await?;
    if ctx.subs.invalidations(&ctx.db) != seen {
        ctx.subs
            .catch_up(&ctx.read_pool, &ctx.db, conn, query_id)
            .await;
    }
    // RT-125: re-assert this replica's row from the live count once the
    // subscription is actually registered, so the +1 this subscribe added is
    // visible to other replicas' checks immediately (not just at the next
    // heartbeat).
    if ctx.multi_instance && sub_cap > 0 {
        let registered = ctx.subs.count_for_db(&ctx.db).await;
        let _ = ctx
            .quotas
            .sub_registry()
            .publish(&ctx.read_pool, &ctx.instance_id, &ctx.db, registered)
            .await;
    }
    Ok(())
}
