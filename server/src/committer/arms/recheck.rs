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

/// Delays before each later attempt to release a claimed row.
const RELEASE_BACKOFF_SECS: [u64; 5] = [1, 2, 4, 8, 16];

/// Runs `release`, the write that returns a claimed row to `pending`. The fault
/// that stopped the check may stop this write too, and a row left `running` is
/// not claimed again before a restart, so a failure is retried off the
/// committer turn. `release` must be guarded on `status = 'running'`.
pub(super) async fn release_claim<F, Fut>(db: String, id: String, release: F)
where
    F: Fn() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<(), RtDbError>> + Send,
{
    let Err(err) = release().await else {
        return;
    };
    tracing::warn!(db, id, error = %err, "releasing a claimed row failed; retrying");
    tokio::spawn(async move {
        for secs in RELEASE_BACKOFF_SECS {
            tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
            if release().await.is_ok() {
                return;
            }
        }
        tracing::error!(db, id, "claimed row stays running until restart");
    });
}
