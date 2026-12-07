//! Principal and session liveness gating for subscription fan-out (QA-003
//! split, SEC-301): one bounded liveness check per unique credential per
//! batch, dead credentials drop their subscriptions, transient failures retain
//! but suppress this pass's pushes (fail-closed).

use std::collections::HashMap;

use futures::StreamExt;

use super::{DbSubs, FAN_OUT_CONCURRENCY, SubEntry};
use crate::error::RtDbError;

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
    entries: &DbSubs,
    mut check: F,
) -> HashMap<String, HostLive>
where
    F: FnMut(crate::auth::Principal, bool) -> Fut,
    Fut: std::future::Future<Output = Result<(), RtDbError>>,
{
    let principals: HashMap<_, _> = entries
        .values()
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
    entries: &DbSubs,
    mut check: F,
) -> HashMap<String, HostLive>
where
    F: FnMut(String) -> Fut,
    Fut: std::future::Future<Output = Result<(), RtDbError>>,
{
    let hashes: std::collections::HashSet<String> = entries
        .values()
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
