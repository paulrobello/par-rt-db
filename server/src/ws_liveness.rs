//! Per-connection credential-liveness registry (RT-008).
//!
//! A WS connection authenticates once at the handshake, then re-checks
//! authorization per op (`authorize_op`) and once per ping cycle. Between
//! those checks a REVOKED credential keeps receiving fan-out on its open
//! connection — `flush_once` fans out to every session with no credential
//! check of its own, and the presence `Session` deliberately carries no
//! credential (the wire `AuthedUser` strips it), so the manager cannot
//! re-validate on its own. This registry closes that window: the WS handler
//! registers a check closure per connection at auth time, and a task
//! (`run_sweep_task`) sweeps the registry on a slow fixed cadence — a
//! connection whose `authorize_op` now fails has
//! its outbound close flag set (the writer loop tears it down and the normal
//! exit path evicts its subscriptions and presence sessions) and is removed
//! here so later sweeps skip it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use crate::presence::PresenceManager;
use crate::subs::ConnId;

/// How often the sweep task checks every registered connection. The window a
/// revoked credential can keep receiving fan-out is bounded by this — well
/// under the ping-cycle bound the per-op checks alone provide.
pub(crate) const SWEEP_INTERVAL_MS: u64 = 5_000;

type CheckFuture = std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send>>;
type Check = Arc<dyn Fn() -> CheckFuture + Send + Sync>;

struct Entry {
    db: String,
    /// `true` when the connection's credentials are still valid; `false`
    /// means the sweep should tear the connection down.
    check: Check,
}

fn registry() -> &'static Mutex<HashMap<ConnId, Entry>> {
    static REGISTRY: OnceLock<Mutex<HashMap<ConnId, Entry>>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Registers a connection's liveness check. Called by the WS handler once
/// auth succeeds; `check` re-runs the same `authorize_op` seam the per-op
/// paths use.
pub(crate) fn register(conn_id: ConnId, db: String, check: Check) {
    registry()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(conn_id, Entry { db, check });
}

/// Removes a connection's registration (the WS handler's exit path).
pub(crate) fn unregister(conn_id: ConnId) {
    registry()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&conn_id);
}

/// One sweep: run every registered check; a failed check's connection is
/// unregistered here and its presence sessions evicted for its db. Closing
/// the socket itself is the check closure's job (it holds the connection's
/// `Outbound` handle) so the standard exit path also runs.
pub(crate) async fn sweep(presence: &PresenceManager) {
    let entries: Vec<(ConnId, String, Check)> = {
        let map = registry().lock().unwrap_or_else(|e| e.into_inner());
        map.iter()
            .map(|(conn, e)| (*conn, e.db.clone(), e.check.clone()))
            .collect()
    };
    for (conn, db, check) in entries {
        let alive = (check)().await;
        if !alive {
            tracing::warn!(conn = conn, db = %db, "liveness sweep: connection failed re-auth; evicting");
            unregister(conn);
            presence.remove_conn(&db, conn).await;
        }
    }
}

/// Sweeps every [`SWEEP_INTERVAL_MS`], in a task of its own: a sweep awaits one
/// credential check per connection and must not hold back presence broadcasts.
pub(crate) fn run_sweep_task(presence: Arc<PresenceManager>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let period = std::time::Duration::from_millis(SWEEP_INTERVAL_MS);
        let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            sweep(&presence).await;
        }
    })
}
