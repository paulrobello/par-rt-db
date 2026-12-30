//! The re-check a stored job or run passes before it fires, shared by the
//! scheduled and workflow arms.

use crate::committer::*;
use crate::error::ErrorCode;

/// Why stored work may not fire now.
pub(super) enum Refire {
    /// The credential no longer allows it; the job or run stops.
    Refused(String),
    /// The check itself could not run; the work is left to fire later.
    Unavailable(RtDbError),
}

impl From<sqlx::Error> for Refire {
    fn from(err: sqlx::Error) -> Self {
        Refire::Unavailable(err.into())
    }
}

fn refused(reason: &str) -> Refire {
    Refire::Refused(reason.to_string())
}

/// Re-checks the machine token that enqueued `txn` against its live row, and
/// returns the principal carrying its current restrictions (IMP-050).
pub(super) async fn token_principal(
    ctx: &CommitterCtx,
    token_id: &str,
    txn: &Transaction,
) -> Result<PrincipalCtx, Refire> {
    type LiveToken = (
        bool,
        Option<Vec<String>>,
        Option<String>,
        Option<sqlx::types::Json<par_rt_db_core::insert_values::InsertValues>>,
    );
    let live: Option<LiveToken> = sqlx::query_as(
        "SELECT (expires_at IS NULL OR expires_at > $2), tables, owner, insert_values \
         FROM rtdb_auth.machine_tokens WHERE id = $1 AND NOT revoked",
    )
    .bind(token_id)
    .bind(now_ms())
    .fetch_optional(&ctx.pool)
    .await?;
    let Some((unexpired, tables, owner, insert_values)) = live else {
        return Err(refused("enqueuer token revoked or deleted"));
    };
    if !unexpired {
        return Err(refused("enqueuer token expired"));
    }
    // An owner-scoped token may not schedule at all, so work it enqueued before
    // the scope was added may not fire either.
    if owner.is_some() {
        return Err(refused("enqueuer token is now owner-scoped"));
    }
    let token_ctx = PrincipalCtx {
        token_id: Some(token_id.to_string()),
        tables,
        insert_values: insert_values.map(|rules| rules.0),
        ..PrincipalCtx::bypass()
    };
    if crate::txn::authorize_txn_tables(&token_ctx, txn).is_err() {
        return Err(refused(
            "enqueuer token scope narrowed; job tables no longer authorized",
        ));
    }
    match crate::txn::authorize_deferred_inserts(&token_ctx, &ctx.pool, &ctx.schemas, &ctx.db, txn)
        .await
    {
        Ok(()) => Ok(token_ctx),
        Err(err) if err.code == ErrorCode::Forbidden => Err(refused(
            "enqueuer token scope narrowed; job inserts no longer authorized",
        )),
        Err(err) => Err(Refire::Unavailable(err)),
    }
}

/// Whether `err` is the quiesce fence refusing a write admitted at
/// `admission_epoch`. The fence epoch never moves back, so this still holds
/// after a release. An unreadable fence counts as a refusal: releasing a claim
/// is recoverable, failing the work is not.
pub(super) async fn fence_refused(
    ctx: &CommitterCtx,
    err: &RtDbError,
    admission_epoch: i64,
) -> bool {
    if err.code != ErrorCode::ReadOnly {
        return false;
    }
    let fenced: Result<Option<bool>, sqlx::Error> = sqlx::query_scalar(
        "SELECT quiesced OR admission_fence_epoch > $2 FROM rtdb_auth.databases WHERE name = $1",
    )
    .bind(&ctx.db)
    .bind(admission_epoch)
    .fetch_optional(&ctx.pool)
    .await;
    !matches!(fenced, Ok(Some(false) | None))
}

/// Runs `write`, the bookkeeping for a claimed row, with
/// [`scheduler::write_claim`]'s retry. It goes to the shared pool: a lease
/// connection that broke cannot carry it.
pub(in crate::committer) async fn write_claim<F, Fut>(ctx: &CommitterCtx, id: &str, write: F)
where
    F: Fn(PgPool, String, String) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<(), RtDbError>> + Send,
{
    let (pool, db, row) = (ctx.read_pool.clone(), ctx.db.clone(), id.to_string());
    scheduler::write_claim(
        ctx.read_pool.clone(),
        ctx.db.clone(),
        id.to_string(),
        ctx.lease_lost.clone(),
        move || write(pool.clone(), db.clone(), row.clone()),
    )
    .await;
}

/// Returns a claimed job to `pending`, untouched.
pub(in crate::committer) async fn release_job(ctx: &CommitterCtx, id: &str) {
    write_claim(ctx, id, |pool, db, id| async move {
        scheduler::release_claimed(&pool, &db, &id).await
    })
    .await;
}

/// Returns a claimed workflow run to `pending`, untouched.
pub(in crate::committer) async fn release_run(ctx: &CommitterCtx, id: &str) {
    write_claim(ctx, id, |pool, db, id| async move {
        crate::workflows::release_claimed(&pool, &db, &id).await
    })
    .await;
}
