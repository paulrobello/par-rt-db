//! Unauthenticated `/healthz` diagnostics. Returns a JSON object identifying
//! which build is live and whether Postgres is reachable, so an operator can
//! answer "what's running, and is it healthy?" without SSH.
//!
//! Security: the route is **unauthenticated** — the body is built only from
//! build identity, reachability, aggregate committer queue gauges, and the
//! pool-probe latency, never from `Config` (no tokens, secrets, OAuth
//! credentials, allowlists, or internal hostnames). Reachability is probed
//! with a bounded `SELECT 1`, never a value-bearing query.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::AppState;
use crate::metrics::ListenerSnapshot;

/// Unix seconds the binary was built, injected by `build.rs` as a string so
/// the const-eval is a plain `&str`; parsed to RFC3339 per request.
const BUILD_TIMESTAMP_SECS: &str = env!("BUILD_TIMESTAMP_SECS");

/// Cap the Postgres probe so a hung DB can never stall the health check.
const POSTGRES_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// One cross-replica LISTEN loop as `/healthz` reports it (ENH-058).
#[derive(Serialize)]
pub struct ListenerHealthView {
    pub connected: bool,
    /// Unix milliseconds of the last connected/disconnected change.
    pub since_ms: i64,
    pub reconnects: u64,
}

/// True when any listener has been disconnected for longer than
/// `threshold_ms` as of `now_ms` (unix milliseconds). Pure so the threshold
/// math is unit-testable with a fake clock.
pub fn listener_disconnected(
    listeners: &[ListenerSnapshot],
    now_ms: i64,
    threshold_ms: u64,
) -> bool {
    let threshold = i64::try_from(threshold_ms).unwrap_or(i64::MAX);
    listeners
        .iter()
        .any(|l| !l.connected && now_ms.saturating_sub(l.since_ms) > threshold)
}

#[derive(Serialize)]
pub struct HealthReport {
    pub status: &'static str,
    // SEC-129: build fingerprint fields are admin-only — omitted from the
    // unauthenticated response so an anonymous prober cannot pin the exact
    // deployed version / commit. Populated only when the request carries a
    // valid admin bearer.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git_commit: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub build_timestamp: Option<String>,
    pub started_at: String,
    pub uptime_seconds: u64,
    pub postgres: bool,
    /// Committer-watchdog signal: why the write path is degraded, when the
    /// sustained queue-wait rule trips (see `watchdog.rs`). With the pool
    /// watchdog below this is the PRIMARY reason — the first element of
    /// `degraded_reasons`, pool-stall first because a postgres I/O stall
    /// (the 2026-11-16 episode class) trips the pool flag first and the
    /// committer backlog second. The HTTP status stays bound to `postgres`
    /// so probers and the container healthcheck keep treating this route as
    /// alive. INVARIANT (additive-only wire surface): existing consumers
    /// parse `status`/`postgres`/`degraded_reason`; new watchdog reasons
    /// arrive as new values here plus the `degraded_reasons` list, never by
    /// reshaping the body.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub degraded_reason: Option<&'static str>,
    /// Every currently-tripped degradation reason, in stable order
    /// (pool-stall first, committer second). Additive superset of
    /// `degraded_reason` for consumers that must not lose the committer
    /// signal when both watchdogs fire during the same episode. Empty when
    /// healthy (the field is omitted).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub degraded_reasons: Vec<&'static str>,
    /// Last completed pool-probe latency (bounded acquire + `SELECT 1`
    /// through the connection pool), microseconds — the DB-stall signal
    /// (see `pool_watch.rs`). Absent until the monitor's first probe
    /// completes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pool_probe_wait_us: Option<u64>,
    /// Last watchdog sample of the committer queue-wait p99, microseconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub committer_queue_wait_p99_us: Option<u64>,
    /// Last sampled per-db committer queue depth (best-effort; see the
    /// gauge docs in `metrics`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub committer_queue_depth: Option<u64>,
    /// Per-listener LISTEN state keyed by listener name, present only when
    /// `RTDB_MULTI_INSTANCE=true` (ENH-058). Omitted otherwise, so the
    /// single-instance body is unchanged. A listener down past
    /// `RTDB_LISTENER_DOWN_DEGRADED_MS` adds `listener_disconnected` to
    /// `degraded_reasons`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub listeners: Option<BTreeMap<String, ListenerHealthView>>,
    /// `RTDB_*` names of the hot knobs that are set in env yet not in effect
    /// because the persisted `rtdb_config` row (or a live `PATCH
    /// /admin/config`) pins a different value: the same detection as the
    /// boot WARN (IMP-003). Names only, never values, because this body is
    /// unauthenticated and some env values are secrets. Omitted when no knob
    /// is overridden, so the common body is unchanged.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub hot_overridden: Vec<&'static str>,
}

/// `GET /healthz`: 200 + `{status:"ok"}` when Postgres is reachable, 503 +
/// `{status:"degraded"}` otherwise. The body shape is identical either way
/// for the liveness fields; the build fingerprint is included only for an
/// admin-authenticated request (SEC-129).
pub async fn handler(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let postgres = postgres_reachable(&state.pool).await;
    let now = std::time::SystemTime::now();
    let uptime_seconds = now
        .duration_since(state.runtime.started_at)
        .map(|d| d.as_secs())
        .unwrap_or(0);

    // SEC-129: include the build fingerprint only when admin-authed.
    let fingerprint = crate::admin_fingerprint(&state, &headers).await;
    let (version, git_commit, build_timestamp) = match fingerprint {
        Some((v, c)) => (
            Some(v),
            Some(c),
            Some(fmt_secs(BUILD_TIMESTAMP_SECS.parse().unwrap_or(0))),
        ),
        None => (None, None, None),
    };

    // Watchdog samples: aggregate queue gauges + the pool probe latency only
    // (no config or secrets), so they stay inside the unauthenticated body
    // contract. `degraded_reasons` lists every tripped watchdog, pool-stall
    // first (the postgres I/O episode class trips it before the committer
    // backlog builds); `degraded_reason` mirrors the first element for the
    // existing single-reason consumers.
    let watch = state.runtime.metrics.committer_watch_sample();
    let mut degraded_reasons: Vec<&'static str> = Vec::new();
    if state.runtime.metrics.pool_stalled() {
        degraded_reasons.push("pool_stalled");
    }
    if state.runtime.metrics.committer_degraded() {
        degraded_reasons.push("committer_queue_sustained_wait");
    }
    let listeners = state.config.multi_instance.enabled.then(|| {
        let snapshots = state.runtime.metrics.listener_snapshots();
        if listener_disconnected(
            &snapshots,
            crate::metrics::unix_ms(),
            state.config.listener_down_degraded_ms,
        ) {
            degraded_reasons.push("listener_disconnected");
        }
        snapshots
            .iter()
            .map(|l| {
                (
                    l.listener.as_str().to_string(),
                    ListenerHealthView {
                        connected: l.connected,
                        since_ms: l.since_ms,
                        reconnects: l.reconnects,
                    },
                )
            })
            .collect()
    });
    let report = HealthReport {
        status: if postgres { "ok" } else { "degraded" },
        version,
        git_commit,
        build_timestamp,
        started_at: DateTime::<Utc>::from(state.runtime.started_at).to_rfc3339(),
        uptime_seconds,
        postgres,
        degraded_reason: degraded_reasons.first().copied(),
        degraded_reasons,
        pool_probe_wait_us: state.runtime.metrics.pool_probe_wait_us(),
        committer_queue_wait_p99_us: Some(watch.queue_wait_p99_us),
        committer_queue_depth: Some(watch.queue_depth),
        listeners,
        hot_overridden: crate::config::overridden_env_knob_names(&state.runtime.hot.load()),
    };

    let code = if postgres {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (code, Json(report)).into_response()
}

async fn postgres_reachable(pool: &sqlx::PgPool) -> bool {
    matches!(
        tokio::time::timeout(
            POSTGRES_PROBE_TIMEOUT,
            sqlx::query_scalar::<_, i32>("SELECT 1").fetch_one(pool),
        )
        .await,
        Ok(Ok(1))
    )
}

fn fmt_secs(secs: u64) -> String {
    DateTime::<Utc>::from_timestamp(secs as i64, 0)
        .map(|t| t.to_rfc3339())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::NotifyListener;

    fn snap(connected: bool, since_ms: i64) -> ListenerSnapshot {
        ListenerSnapshot {
            listener: NotifyListener::Schema,
            connected,
            since_ms,
            reconnects: 0,
        }
    }

    #[test]
    fn health_listener_down_trips_only_past_the_threshold() {
        let down = [snap(false, 1_000)];
        // Exactly at the threshold is not "longer than" it.
        assert!(!listener_disconnected(&down, 31_000, 30_000));
        assert!(listener_disconnected(&down, 31_001, 30_000));
    }

    #[test]
    fn health_connected_listener_never_trips_and_none_means_healthy() {
        assert!(!listener_disconnected(&[snap(true, 0)], i64::MAX, 30_000));
        assert!(!listener_disconnected(&[], i64::MAX, 30_000));
    }

    #[test]
    fn health_any_one_down_listener_trips() {
        let mixed = [snap(true, 0), snap(false, 0)];
        assert!(listener_disconnected(&mixed, 60_000, 30_000));
    }

    #[test]
    fn health_report_omits_listeners_when_absent() {
        let report = HealthReport {
            status: "ok",
            version: None,
            git_commit: None,
            build_timestamp: None,
            started_at: String::new(),
            uptime_seconds: 0,
            postgres: true,
            degraded_reason: None,
            degraded_reasons: Vec::new(),
            pool_probe_wait_us: None,
            committer_queue_wait_p99_us: None,
            committer_queue_depth: None,
            listeners: None,
            hot_overridden: Vec::new(),
        };
        let json = serde_json::to_string(&report).unwrap();
        assert!(!json.contains("listeners"), "{json}");
        assert!(!json.contains("hot_overridden"), "{json}");
    }
}
