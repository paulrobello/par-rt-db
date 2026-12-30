//! Principal and session liveness gating for subscription fan-out (QA-003
//! split, SEC-301): one bounded liveness check per unique credential per
//! batch, dead credentials drop their subscriptions, transient failures retain
//! but suppress this pass's pushes (fail-closed).

use std::collections::{HashMap, HashSet};

use futures::StreamExt;
use sqlx::PgPool;

use super::{ConnId, DbSubs, FAN_OUT_CONCURRENCY, SubEntry};
use crate::error::RtDbError;
use crate::protocol::ServerMessage;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum HostLive {
    Live,
    Dead,
    Transient,
}

fn classify(result: Result<(), RtDbError>) -> HostLive {
    match result {
        Ok(()) => HostLive::Live,
        Err(error)
            if matches!(
                error.code,
                crate::error::ErrorCode::Unauthorized | crate::error::ErrorCode::Forbidden
            ) =>
        {
            HostLive::Dead
        }
        Err(_) => HostLive::Transient,
    }
}

/// One liveness key per unique credential. An admin-bypass subscription and a
/// per-row subscription on the same session are distinct keys because they run
/// different checks (admin allowlist membership versus per-database
/// `authorize`).
fn principal_key(entry: &SubEntry) -> Option<String> {
    Some(match entry.live_principal.as_ref()? {
        crate::auth::Principal::Machine { token_id, .. } => format!("machine:{token_id}"),
        crate::auth::Principal::User {
            user_id,
            session_hash,
            ..
        } => {
            let tag = if entry.principal_ctx.admin {
                "admin"
            } else {
                "user"
            };
            format!("{tag}:{user_id}:{}", session_hash.as_deref().unwrap_or(""))
        }
    })
}

/// SEC-301 push-path re-authorization: one bounded check per UNIQUE credential
/// per batch (never per subscription). `check` receives the live principal and
/// whether the subscription was admitted through the admin bypass. `Dead`
/// (unauthorized/forbidden) is terminal; any other error is `Transient` and
/// must not sever healthy subscribers.
pub(super) async fn principal_liveness<F, Fut>(
    entries: &[&SubEntry],
    mut check: F,
) -> HashMap<String, HostLive>
where
    F: FnMut(crate::auth::Principal, bool) -> Fut,
    Fut: std::future::Future<Output = Result<(), RtDbError>>,
{
    let principals: HashMap<_, _> = entries
        .iter()
        .filter_map(|entry| {
            Some((
                principal_key(entry)?,
                (entry.live_principal.clone()?, entry.principal_ctx.admin),
            ))
        })
        .collect();
    futures::stream::iter(principals)
        .map(|(key, (principal, admin))| {
            let future = check(principal, admin);
            async move { (key, classify(future.await)) }
        })
        .buffer_unordered(FAN_OUT_CONCURRENCY)
        .collect()
        .await
}

pub(super) fn apply_principal_liveness(entries: &mut DbSubs, states: &HashMap<String, HostLive>) {
    // Definitive revocation, expiry or de-authorization is terminal. Database
    // failures only suppress this pass's pushes; retain subscriptions so a
    // transient outage can recover.
    entries.retain(|_, entry| {
        principal_key(entry).is_none_or(|key| states.get(&key) != Some(&HostLive::Dead))
    });
}

/// Publication gate: a subscription bound to a live principal pushes only on a
/// confirmed `Live` check this pass (fail-closed on `Transient`).
pub(super) fn principal_may_push(entry: &SubEntry, states: &HashMap<String, HostLive>) -> bool {
    match principal_key(entry) {
        None => true,
        Some(key) => states.get(&key) == Some(&HostLive::Live),
    }
}

/// Fan-out session liveness: one bounded liveness check per UNIQUE session
/// hash per batch (never per subscription), so N subscriptions on one session
/// cost one query. `Dead` is terminal (revoked by any path or expired);
/// `Transient` suppresses nothing — a DB failure must not sever healthy
/// subscriptions, mirroring `apply_principal_liveness`.
pub(super) async fn session_liveness<F, Fut>(
    entries: &[&SubEntry],
    mut check: F,
) -> HashMap<String, HostLive>
where
    F: FnMut(String) -> Fut,
    Fut: std::future::Future<Output = Result<(), RtDbError>>,
{
    let hashes: std::collections::HashSet<String> = entries
        .iter()
        .filter_map(|entry| entry.principal_ctx.session_hash.clone())
        .collect();
    futures::stream::iter(hashes)
        .map(|hash| {
            let future = check(hash.clone());
            async move { (hash, classify(future.await)) }
        })
        .buffer_unordered(FAN_OUT_CONCURRENCY)
        .collect()
        .await
}

pub(super) fn apply_session_liveness(entries: &mut DbSubs, states: &HashMap<String, HostLive>) {
    entries.retain(|_, entry| {
        entry
            .principal_ctx
            .session_hash
            .as_ref()
            .is_none_or(|hash| states.get(hash) != Some(&HostLive::Dead))
    });
}

/// Publication gate mirroring `principal_may_push`: a session-backed subscription
/// pushes only on a confirmed `Live` check this pass. A `Transient` lookup
/// failure SUPPRESSES this pass's pushes while retaining the subscription —
/// the same fail-closed posture as principals — which costs nothing extra
/// during a real Postgres outage (the re-run itself needs the database).
pub(super) fn session_may_push(entry: &SubEntry, states: &HashMap<String, HostLive>) -> bool {
    match entry.principal_ctx.session_hash.as_ref() {
        None => true,
        Some(hash) => states.get(hash) == Some(&HostLive::Live),
    }
}

/// The machine-token id behind a subscription, `None` for user, admin and
/// internal subscriptions.
fn machine_token_id(entry: &SubEntry) -> Option<&str> {
    match entry.live_principal.as_ref()? {
        crate::auth::Principal::Machine { token_id, .. } => Some(token_id),
        crate::auth::Principal::User { .. } => None,
    }
}

/// Whether a token's CURRENT allowlist (empty or absent = unrestricted) leaves
/// `table` readable.
pub(super) fn table_in_scope(tables: Option<&[String]>, table: &str) -> bool {
    tables.is_none_or(|list| list.is_empty() || list.iter().any(|t| t == table))
}

fn query_in_scope(tables: Option<&[String]>, query: &crate::query::Query) -> bool {
    table_in_scope(tables, &query.table)
        && query
            .lookups
            .iter()
            .all(|lookup| table_in_scope(tables, &lookup.table))
}

/// Outcome of re-reading the machine tokens' live allowlists for one fan-out
/// pass (RT-043). The stored allowlist is captured at subscribe time and may
/// no longer permit the base table or a lookup table.
#[derive(Default)]
pub(super) struct TokenScope {
    /// Each subscription to end, with the `subscribeErr` text saying why.
    denied: HashMap<(ConnId, String), &'static str>,
    /// The allowlist lookup failed: machine-token pushes are suppressed this
    /// pass (fail closed) while the subscriptions are retained.
    unknown: bool,
}

pub(super) async fn token_scope(
    pool: &PgPool,
    entries: &[(&(ConnId, String), &SubEntry)],
) -> TokenScope {
    let ids: Vec<String> = entries
        .iter()
        .filter_map(|(_, entry)| machine_token_id(entry))
        .collect::<HashSet<_>>()
        .into_iter()
        .map(str::to_string)
        .collect();
    if ids.is_empty() {
        return TokenScope::default();
    }
    let live = match crate::auth::tokens::live_tables_many(pool, &ids).await {
        Ok(live) => live,
        Err(error) => {
            tracing::warn!(error = %error, "token scope lookup failed; suppressing machine-token pushes this pass");
            return TokenScope {
                denied: HashMap::new(),
                unknown: true,
            };
        }
    };
    // RT-420: re-read each token's live owner scope alongside its allowlist so a
    // `PATCH /admin/token` owner change ends the token's live subscriptions at
    // the next fan-out that re-runs one of them, on every replica (the documented cross-replica path; the
    // replica that handled the PATCH also ends them synchronously via
    // `revoke_token_subs`). A failure here fails closed like the allowlist read.
    let live_owner = match crate::auth::tokens::live_owner_many(pool, &ids).await {
        Ok(owner) => owner,
        Err(error) => {
            tracing::warn!(error = %error, "token owner-scope lookup failed; suppressing machine-token pushes this pass");
            return TokenScope {
                denied: HashMap::new(),
                unknown: true,
            };
        }
    };
    let denied = entries
        .iter()
        .filter_map(|&(key, entry)| {
            let token_id = machine_token_id(entry)?;
            let tables = live.get(token_id)?;
            // The allowlist left the base/lookup table, OR the owner scope the
            // subscription was admitted under no longer matches the token's
            // live scope (set/change/clear). Either ends the subscription.
            let out_of_tables = !query_in_scope(tables.as_deref(), &entry.query);
            let owner_changed = live_owner
                .get(token_id)
                .is_some_and(|live| *live != entry.principal_ctx.owner_scope);
            // A lost table is the stronger reason: re-subscribing cannot help.
            let reason = if out_of_tables {
                OUT_OF_SCOPE_MSG
            } else if owner_changed {
                OWNER_CHANGED_MSG
            } else {
                return None;
            };
            Some((key.clone(), reason))
        })
        .collect();
    TokenScope {
        denied,
        unknown: false,
    }
}

/// Error text for a subscription the table allowlist no longer covers (RT-043
/// narrowing, and the mixed fan-out recheck). `adv_r3_token_scope` pins this
/// exact wording — keep it for every table-scope path.
pub(super) const OUT_OF_SCOPE_MSG: &str = "token is not scoped for this table";

/// Error text for a subscription admitted under an owner scope the token no
/// longer has; re-subscribing runs it under the new one.
pub(super) const OWNER_CHANGED_MSG: &str = "token owner scope changed; re-subscribe";

/// Ends a subscription whose scope the token no longer covers, with the same
/// `subscribeErr` FORBIDDEN a fresh subscribe gets. `msg` lets the owner-scope
/// revocation (RT-330/420) explain itself instead of borrowing the
/// table-allowlist wording. The error takes the subscription's outbound slot,
/// so a push still waiting in the connection's queue is replaced by it rather
/// than delivered.
pub(super) fn end_out_of_scope_with(entries: &mut DbSubs, key: &(ConnId, String), msg: &str) {
    end_with_error(entries, key, RtDbError::forbidden(msg));
}

/// Ends a subscription with `subscribeErr`, through its outbound slot.
pub(super) fn end_with_error(entries: &mut DbSubs, key: &(ConnId, String), error: RtDbError) {
    if let Some(entry) = entries.remove(key) {
        let _ = entry.tx.send_coalesced(
            &entry.slot,
            ServerMessage::SubscribeErr {
                query_id: key.1.clone(),
                error,
            },
        );
    }
}

/// `end_out_of_scope_with` with the table-allowlist message (the RT-043/fan-out
/// default).
pub(super) fn end_out_of_scope(entries: &mut DbSubs, key: &(ConnId, String)) {
    end_out_of_scope_with(entries, key, OUT_OF_SCOPE_MSG);
}

pub(super) fn apply_token_scope(entries: &mut DbSubs, scope: &TokenScope) {
    for (key, msg) in &scope.denied {
        end_out_of_scope_with(entries, key, msg);
    }
}

pub(super) fn token_may_push(entry: &SubEntry, scope: &TokenScope) -> bool {
    !scope.unknown || machine_token_id(entry).is_none()
}

/// Every subscription of `token_id` that reads a table outside `tables`.
pub(super) fn out_of_scope_keys(
    entries: &DbSubs,
    token_id: &str,
    tables: Option<&[String]>,
) -> Vec<(ConnId, String)> {
    entries
        .iter()
        .filter(|(_, entry)| {
            machine_token_id(entry) == Some(token_id) && !query_in_scope(tables, &entry.query)
        })
        .map(|(key, _)| key.clone())
        .collect()
}

/// RT-330: EVERY subscription of `token_id`, with no scope test. An owner-scope
/// change rewrites the row filter of every subscription the token registered
/// (they were all admitted under the old scope), so all must end — the
/// table-allowlist predicate above cannot express "in scope for nothing"
/// (`table_in_scope` treats an empty allowlist as unrestricted).
pub(super) fn all_token_keys(entries: &DbSubs, token_id: &str) -> Vec<(ConnId, String)> {
    entries
        .iter()
        .filter(|(_, entry)| machine_token_id(entry) == Some(token_id))
        .map(|(key, _)| key.clone())
        .collect()
}
