//! Webhook delivery registry — the native answer to "trigger external work on
//! document changes" in a no-embedded-JS architecture.
//!
//! When `Config::webhooks_enabled` is set at boot, `execute_txn` enqueues one
//! `rtdb.webhook_deliveries` row per matching webhook INSIDE the write's
//! transaction (ENH-047 — the outbox guarantee: delivery rows commit or roll
//! back with the documents), on the mutate/scheduled/workflow paths. The other
//! durable-write arms (ttl/migrate/merge) keep the best-effort post-commit tap
//! via `enqueue_for_ops`. A background worker
//! (`run_delivery_worker`) drains that outbox and POSTs each payload
//! at-least-once to the registered URL with exponential backoff (capped) and a
//! hard attempt ceiling.

use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rand::Rng;
use rand::rand_core::UnwrapErr;
use rand::rngs::SysRng;
use serde::Serialize;
use sqlx::postgres::PgConnectOptions;
use sqlx::{Connection, PgConnection, PgPool};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;

use crate::db::now_ms;
use crate::error::RtDbError;
use crate::txn::{DocOp, OpKind};

/// Attempts before a row is marked `failed` when the receiver refuses it: any
/// non-2xx answer outside [`MAX_ATTEMPTS_TRANSIENT`], or a payload that cannot
/// be encoded. Kept low because later rows wait behind a retrying one (RT-133).
/// A `failed` row is no longer picked up by `drain_once` (it no longer matches
/// `status IN ('pending','retrying')`).
const MAX_ATTEMPTS: i32 = 6;

/// Attempts for a failure that can pass by itself: a request error, a 5xx, 408
/// or 429. With [`backoff_ms`] the last one comes about 64 minutes after the
/// first, so a restart or deploy of the receiver loses nothing.
const MAX_ATTEMPTS_TRANSIENT: i32 = 20;

/// Backoff ceiling: `2^attempts` seconds, capped at five minutes so a stuck
/// endpoint does not park a row for the lifetime of the process.
const BACKOFF_CAP_MS: i64 = 5 * 60 * 1000;

/// Per-delivery HTTP timeout. Bounded so a hung endpoint releases its
/// webhook's delivery task instead of holding it indefinitely.
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(10);

/// Maximum webhooks delivering at once. Each webhook delivers its own rows
/// sequentially, and (since RT-130) each task attempts at most one row before
/// releasing the permit when the receiver hangs, so a hung receiver holds a
/// permit for at most [`DELIVERY_TIMEOUT`], not for its whole batch.
const DELIVERY_CONCURRENCY: usize = 32;

/// Permits out of [`DELIVERY_CONCURRENCY`] that a webhook whose last attempt
/// failed may not use (RT-223), so any number of hanging receivers cannot
/// occupy the whole pool.
const HEALTHY_RESERVED: usize = 8;

/// Permits out of [`HEALTHY_RESERVED`] that a never-attempted webhook may not
/// use either, so a burst of new hanging receivers cannot take the share of
/// those that have proven they answer.
const PROVEN_FLOOR: usize = 4;

/// Maximum rows of one webhook selected per dispatch tick (RT-130). Bounds how
/// long one webhook's task can hold a global permit: at worst
/// `DRAIN_ROWS_PER_WEBHOOK × DELIVERY_TIMEOUT`. A clean full batch asks for an
/// immediate redispatch (RT-228), so the cap does not limit throughput.
const DRAIN_ROWS_PER_WEBHOOK: i64 = 10;

/// Retention window for delivered outbox rows (IMP-038), the code default of
/// knob `RTDB_WEBHOOK_DELIVERY_RETENTION_DAYS` (0 disables the sweep). The
/// worker's periodic sweep prunes delivered rows older than this and failed
/// rows older than [`FAILED_DELIVERY_RETENTION_MS`]; pending/retrying rows are
/// never pruned.
const DEFAULT_DELIVERY_RETENTION_MS: i64 = 7 * 24 * 3600 * 1000;

/// Terminal `failed` rows are kept longer than delivered ones (an operator may
/// want to redeliver them) before the sweep removes them.
const FAILED_DELIVERY_RETENTION_MS: i64 = 30 * 24 * 3600 * 1000;

/// How often the delivery worker runs the retention sweep. The sweep itself is
/// a single indexed DELETE; polling this rarely keeps it invisible.
const RETENTION_SWEEP_INTERVAL: Duration = Duration::from_secs(60);

/// Default overlap window after `rotateSecret` (IMP-039): for this long,
/// deliveries carry both the new and the old secret's `v1=` signature tags so
/// receivers can update their stored secret without losing events. Knob
/// `RTDB_WEBHOOK_SECRET_OVERLAP_MINUTES` (0 disables the old tag).
const DEFAULT_SECRET_OVERLAP_MS: i64 = 24 * 3600 * 1000;

/// Parses a whole-number webhook knob into milliseconds. Unset or blank is
/// `Ok(None)` (use the default); junk is an error naming the knob (IMP-063).
pub fn parse_duration_knob(
    name: &str,
    raw: Option<&str>,
    unit_ms: i64,
) -> Result<Option<i64>, String> {
    let Some(raw) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return Ok(None);
    };
    raw.parse::<u64>()
        .map(|n| Some(i64::try_from(n).unwrap_or(i64::MAX).saturating_mul(unit_ms)))
        .map_err(|_| format!("{name} must be a non-negative whole number (got '{raw}')"))
}

/// Reads a webhook knob from the environment. A junk value logs a warning and
/// keeps `default_ms` rather than silently disabling anything.
fn duration_knob(name: &str, unit_ms: i64, default_ms: i64) -> i64 {
    let raw = std::env::var_os(name).map(|v| v.to_string_lossy().into_owned());
    match parse_duration_knob(name, raw.as_deref(), unit_ms) {
        Ok(value) => value.unwrap_or(default_ms),
        Err(err) => {
            tracing::warn!(default_ms, "{err}; using the default");
            default_ms
        }
    }
}

/// `RTDB_WEBHOOK_DELIVERY_RETENTION_DAYS` in milliseconds (0 disables the
/// sweep), default [`DEFAULT_DELIVERY_RETENTION_MS`].
fn delivery_retention_ms() -> i64 {
    duration_knob(
        "RTDB_WEBHOOK_DELIVERY_RETENTION_DAYS",
        24 * 3600 * 1000,
        DEFAULT_DELIVERY_RETENTION_MS,
    )
}

/// `RTDB_WEBHOOK_SECRET_OVERLAP_MINUTES` in milliseconds (0 disables the
/// old-secret tag), default [`DEFAULT_SECRET_OVERLAP_MS`].
fn secret_overlap_ms() -> i64 {
    duration_knob(
        "RTDB_WEBHOOK_SECRET_OVERLAP_MINUTES",
        60 * 1000,
        DEFAULT_SECRET_OVERLAP_MS,
    )
}

/// Poll interval for the delivery worker. Short enough that a freshly-enqueued
/// row is picked up promptly; long enough that an idle worker does not spin.
const WORKER_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Maximum rows selected per dispatch pass: a full batch for every permit.
const DRAIN_BATCH: i64 = DELIVERY_CONCURRENCY as i64 * DRAIN_ROWS_PER_WEBHOOK;

/// Truncation ceiling for `last_error` so a verbose upstream response body
/// cannot bloat the deliveries table.
const MAX_ERROR_LEN: usize = 500;

/// Lowercase wire name of an `OpKind`, matching `OpKind`'s `rename_all =
/// "lowercase"` serde attribute so the webhook payload's `kind` field agrees
/// with the op-feed's serialized `kind` (and the audit row's `op` column).
fn op_kind_name(kind: OpKind) -> &'static str {
    match kind {
        OpKind::Insert => "insert",
        OpKind::Patch => "patch",
        OpKind::Replace => "replace",
        OpKind::Delete => "delete",
        OpKind::Upsert => "upsert",
    }
}

/// The JSON body POSTed to each registered webhook URL. Shape matches
/// `op_feed::OpEvent` (`{db, table, docId, kind, ts, owner}`, camelCase) plus a
/// `source` tag indicating which committer arm produced it (`"mutate"`,
/// `"scheduled"`, `"workflow"`, `"ttl"`, `"migrate"`, `"merge"`, `"bulk"` or
/// `"purge"`). The body carries no `seq`/`feedEpoch`; the stable per-delivery
/// identifier is the `X-Rtdb-Delivery-Id` request header (the outbox row id).
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookPayload {
    pub db: String,
    #[serde(rename = "table")]
    pub table: String,
    pub doc_id: String,
    pub kind: String,
    pub ts: i64,
    /// The user who made the write, never the row's `ownerField` value: the
    /// same meaning as in the op feed and the audit log. `None` for machine
    /// tokens, the admin key and system writes.
    pub owner: Option<String>,
    pub source: &'static str,
}

/// One registered webhook. `tbl = None` means "all tables"; `events` contains
/// op names (`insert`/`patch`/`replace`/`delete`/`upsert`) or the single
/// element `*` to match every event. `secret` is the per-webhook HMAC key used
/// to sign each delivery (`X-Rtdb-Signature`); always set after boot backfill,
/// surfaced in the admin response so an operator can copy it to the receiver
/// (SEC-115).
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Webhook {
    pub id: i64,
    pub db: String,
    #[serde(rename = "table")]
    pub tbl: Option<String>,
    pub url: String,
    pub events: Vec<String>,
    pub created_at: i64,
    pub enabled: bool,
    pub secret: Option<String>,
}

/// Exponential backoff in milliseconds for the next retry after `attempts`
/// failures: `2^attempts` seconds, capped at [`BACKOFF_CAP_MS`]. Monotonically
/// non-decreasing in `attempts` until the cap, and overflow-safe for any
/// sane input (a `checked_pow`/`saturating_mul` chain, never panics).
fn backoff_ms(attempts: i32) -> i64 {
    let exp = attempts.max(0) as u32;
    let secs = 2_i64.checked_pow(exp).unwrap_or(i64::MAX);
    secs.saturating_mul(1000).min(BACKOFF_CAP_MS)
}

/// Char-boundary-safe truncation of an error/status string for the
/// `last_error` column, with an ellipsis marker when truncated.
fn truncate_error(s: &str) -> String {
    if s.len() <= MAX_ERROR_LEN {
        return s.to_string();
    }
    let mut end = MAX_ERROR_LEN;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &s[..end])
}

/// `true` for IP addresses a webhook must never target — the SSRF denylist
/// (SEC-001, SEC-005). Covers loopback, private (RFC1918), link-local
/// (including the `169.254.169.254` cloud-metadata IP), unspecified,
/// multicast, broadcast, IPv6 unique-local/link-local, the shared-address
/// space `100.64.0.0/10` (CGNAT), the benchmarking range `198.18.0.0/15`,
/// and the NAT64 translation prefixes (`64:ff9b::/96` embedded IPv4 is
/// re-checked against the V4 table; `64:ff9b:1::/48` local-use is blocked
/// outright) and `2002::/16` 6to4 (embedded IPv4 re-checked). Pure (no I/O)
/// so it is unit-testable.
pub fn is_blocked_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_blocked_v4(v4),
        IpAddr::V6(v6) => is_blocked_v6(v6),
    }
}

/// IPv4 SSRF denylist as `(network, prefix length)` rows. A
/// candidate is blocked when it falls inside any row ([`in_v4_net`]).
const BLOCKED_V4_NETS: &[(Ipv4Addr, u8)] = &[
    // "this network" / unspecified source.
    (Ipv4Addr::new(0, 0, 0, 0), 8),
    // RFC1918 private.
    (Ipv4Addr::new(10, 0, 0, 0), 8),
    (Ipv4Addr::new(172, 16, 0, 0), 12),
    (Ipv4Addr::new(192, 168, 0, 0), 16),
    // Loopback.
    (Ipv4Addr::new(127, 0, 0, 0), 8),
    // Link-local, which includes the cloud-metadata IP 169.254.169.254
    // (AWS/Azure/GCP).
    (Ipv4Addr::new(169, 254, 0, 0), 16),
    // CGNAT shared address space (RFC6598). Not globally routable; blocks
    // reach into carrier/VPN inner nets.
    (Ipv4Addr::new(100, 64, 0, 0), 10),
    // RFC2544 benchmarking; used by some VPNs and sandboxes as an internal
    // range.
    (Ipv4Addr::new(198, 18, 0, 0), 15),
    // IETF protocol assignments (RFC6890).
    (Ipv4Addr::new(192, 0, 0, 0), 24),
    // Multicast.
    (Ipv4Addr::new(224, 0, 0, 0), 4),
    // Reserved for future use (RFC1112).
    (Ipv4Addr::new(240, 0, 0, 0), 4),
    // Broadcast.
    (Ipv4Addr::new(255, 255, 255, 255), 32),
];

/// True when `ip` lies inside `network/prefix`.
fn in_v4_net(ip: Ipv4Addr, network: Ipv4Addr, prefix: u8) -> bool {
    let mask = u32::MAX.checked_shl(32 - u32::from(prefix)).unwrap_or(0);
    u32::from(ip) & mask == u32::from(network) & mask
}

fn is_blocked_v4(ip: Ipv4Addr) -> bool {
    BLOCKED_V4_NETS
        .iter()
        .any(|&(network, prefix)| in_v4_net(ip, network, prefix))
}

/// The IPv4 address carried in two consecutive 16-bit IPv6 segments.
fn v4_from_segments(hi: u16, lo: u16) -> Ipv4Addr {
    Ipv4Addr::new(
        (hi >> 8) as u8,
        (hi & 0xff) as u8,
        (lo >> 8) as u8,
        (lo & 0xff) as u8,
    )
}

fn is_blocked_v6(v: Ipv6Addr) -> bool {
    // ::ffff:a.b.c.d — IPv4-mapped. The `url` crate parses
    // `[::ffff:169.254.169.254]` as an Ipv6 host, so without this the V4
    // table would never be consulted for it.
    if let Some(v4) = v.to_ipv4_mapped() {
        return is_blocked_v4(v4);
    }
    let seg = v.segments();
    // 64:ff9b:1::/48 — local-use NAT64 (RFC8215): always an internal
    // translation target. Blocked before the /96 extraction below.
    if seg[0] == 0x64 && seg[1] == 0xff9b && seg[2] == 0x0001 {
        return true;
    }
    // ::ffff:0:a.b.c.d/96 — SIIT translated addresses (RFC2765), and
    // 2001::/32 — Teredo. Both tunnel or translate to an embedded IPv4.
    if seg[..6] == [0, 0, 0, 0, 0xffff, 0] || seg[..2] == [0x2001, 0] {
        return true;
    }
    // 64:ff9b::/96 — stateless NAT64. The last 32 bits carry the literal IPv4
    // the translator maps to — extract and re-check it against the V4 table so
    // `64:ff9b::a9fe:a9fe` (169.254.169.254) cannot smuggle the metadata IP
    // past the denylist.
    if seg[..6] == [0x64, 0xff9b, 0, 0, 0, 0] {
        return is_blocked_v4(v4_from_segments(seg[6], seg[7]));
    }
    // 2002::/16 — 6to4. Segments 1-2 carry the embedded IPv4; re-check it the
    // same way.
    if seg[0] == 0x2002 {
        return is_blocked_v4(v4_from_segments(seg[1], seg[2]));
    }
    let blocked =
        // ::1 — loopback.
        v.is_loopback()
        // :: — unspecified.
        || v.is_unspecified()
        // fe80::/10 — link-local.
        || v.is_unicast_link_local()
        // fec0::/10 — deprecated site-local.
        || (seg[0] & 0xffc0) == 0xfec0
        // ff00::/8 — multicast.
        || v.is_multicast()
        // fc00::/7 — unique-local (RFC4193), the IPv6 RFC1918 analog.
        || (v.octets()[0] & 0xfe) == 0xfc;
    if blocked {
        return true;
    }
    // ::a.b.c.d — deprecated IPv4-compatible form, still routable on some
    // stacks. Must stay after the checks above: `to_ipv4` also matches
    // `::1`/`::`, which map to V4 addresses the table allows.
    v.to_ipv4().is_some_and(is_blocked_v4)
}

/// Generates a fresh 256-bit webhook signing secret as 64 hex chars. Backed by
/// `SysRng` (OS CSPRNG); the value never leaves the server except in the admin
/// list/edit response so an operator can copy it to the receiver. Used at
/// `create_webhook`, on a `rotateSecret` edit, and to backfill any NULL rows
/// at boot.
pub fn generate_secret() -> String {
    let mut bytes = [0u8; 32];
    UnwrapErr(SysRng).fill_bytes(&mut bytes);
    hex::encode(bytes)
}

/// Hex HMAC-SHA256 over `"{ts}.{body}"` using the webhook's secret. The body is
/// the exact byte sequence POSTed to the receiver, so the receiver can
/// recompute the tag over the bytes it received without any normalization
/// ambiguity. Hex (not base64) keeps the header free of `+/=` hazards.
pub fn compute_signature(secret: &str, ts_ms: i64, body: &[u8]) -> String {
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, secret.as_bytes());
    let mut msg = Vec::with_capacity(20 + body.len());
    msg.extend_from_slice(ts_ms.to_string().as_bytes());
    msg.push(b'.');
    msg.extend_from_slice(body);
    hex::encode(ring::hmac::sign(&key, &msg).as_ref())
}

/// Constant-time verification of a delivery signature, mirroring
/// `signed_url::verify`. Returns `false` for a non-hex signature, a mismatched
/// key, or any difference in `ts`/`body` (the compare itself is constant-time
/// via `ring::hmac::verify`; the `false` return for bad hex reveals only
/// "malformed", not a near-miss).
pub fn verify_signature(secret: &str, ts_ms: i64, body: &[u8], sig_hex: &str) -> bool {
    let Ok(sig_bytes) = hex::decode(sig_hex) else {
        return false;
    };
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, secret.as_bytes());
    let mut msg = Vec::with_capacity(20 + body.len());
    msg.extend_from_slice(ts_ms.to_string().as_bytes());
    msg.push(b'.');
    msg.extend_from_slice(body);
    ring::hmac::verify(&key, &msg, &sig_bytes).is_ok()
}

/// reqwest DNS resolver that re-runs the SSRF denylist at connect time (SEC-114
/// TOCTOU close). `validate_webhook_url` already vets the URL at registration,
/// but reqwest performed an INDEPENDENT resolution at connect time with no
/// re-check — a DNS-rebinding attack could land a public-at-registration host
/// on a private/metadata IP at delivery. Wiring this resolver into the delivery
/// client means reqwest's connect-time resolution passes through the same
/// `is_blocked_ip` filter, so a rebind to a blocked IP is rejected (the
/// resolver returns an error → the delivery fails and retries). The single
/// shared delivery client is preserved; no per-delivery client build.
#[derive(Clone, Default)]
struct WebhookDnsResolver;

impl reqwest::dns::Resolve for WebhookDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_string();
        Box::pin(async move {
            // `tokio::net::lookup_host` needs a `host:port` string; the port is
            // irrelevant to resolution (DNS is port-agnostic) and reqwest
            // replaces port 0 with the scheme's conventional port, so 0 is a
            // safe placeholder.
            let resolved: Vec<SocketAddr> = tokio::net::lookup_host(format!("{host}:0"))
                .await
                .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
                    format!("DNS resolution failed for '{host}': {e}").into()
                })?
                .filter(|addr| !is_blocked_ip(addr.ip()))
                .collect();
            if resolved.is_empty() {
                return Err(format!(
                    "'{host}' resolves only to blocked IPs (private/loopback/metadata)"
                )
                .into());
            }
            // Hand back the vetted SocketAddrs (port 0; reqwest fills the real
            // port from the URL scheme). The order is whatever the OS resolver
            // returned — reqwest connects to the first reachable one.
            Ok(Box::new(resolved.into_iter()) as Box<dyn Iterator<Item = SocketAddr> + Send>)
        })
    }
}

/// Trims `raw`, rejects control characters (CR/LF/NUL/tab inside the string are
/// stripped or reinterpreted by the WHATWG parser, so the stored text would
/// differ from the URL requests actually go to), and returns the parsed,
/// normalized form to store and validate.
pub fn normalize_webhook_url(raw: &str) -> Result<String, String> {
    let raw = raw.trim();
    if raw.chars().any(char::is_control) {
        return Err("URL must not contain control characters".into());
    }
    url::Url::parse(raw)
        .map(String::from)
        .map_err(|e| format!("invalid URL: {e}"))
}

/// Validates a webhook target URL against the SSRF policy (SEC-001). When
/// `allow_http` is true (dev flag `RTDB_WEBHOOK_ALLOW_HTTP`) the scheme check
/// and the IP-range denylist are both relaxed so a developer may point a
/// webhook at a local HTTP receiver (`http://127.0.0.1:<port>/...`); this is
/// the only escape hatch and is off by default. In production (`allow_http =
/// false`):
///   - URL must parse with the `https://` scheme (and no embedded credentials).
///   - The host literal, if an IP, must not be in [`is_blocked_ip`]; the host
///     literal, if a name, must not be a known cloud-metadata hostname.
///   - The hostname is resolved via `tokio::net::lookup_host` and rejected if
///     ANY resolved address is in [`is_blocked_ip`]. The delivery client
///     additionally routes connect-time resolution through `WebhookDnsResolver`
///     so a DNS rebind between registration and delivery cannot land the
///     connection on a blocked IP (SEC-114); the worker's
///     `redirect(Policy::none())` closes the redirect bypass.
pub async fn validate_webhook_url(url: &str, allow_http: bool) -> Result<(), String> {
    let Some((host, port)) = check_webhook_url(url, allow_http)? else {
        return Ok(());
    };
    // Hostname: resolve and reject if any address lands in a blocked range.
    let resolved = tokio::net::lookup_host(format!("{host}:{port}"))
        .await
        .map_err(|e| format!("DNS resolution failed for '{host}': {e}"))?;
    for addr in resolved {
        if is_blocked_ip(addr.ip()) {
            return Err(format!(
                "'{host}' resolves to blocked IP {} (private/loopback/metadata)",
                addr.ip()
            ));
        }
    }
    Ok(())
}

/// The synchronous half of [`validate_webhook_url`]: everything that needs no
/// DNS. Shared with the delivery worker, which re-runs it on the stored URL for
/// every POST so tightening `RTDB_WEBHOOK_ALLOW_HTTP` also governs webhooks
/// registered while it was on (the connect-time resolver never sees IP-literal
/// hosts). Returns `Some((host, port))` when the host is a name that still needs
/// resolving, `None` when the URL is fully vetted.
fn check_webhook_url(url: &str, allow_http: bool) -> Result<Option<(String, u16)>, String> {
    let parsed = url::Url::parse(url).map_err(|e| format!("invalid URL: {e}"))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("URL must not contain embedded credentials".into());
    }
    let scheme = parsed.scheme().to_ascii_lowercase();
    let scheme_ok = scheme == "https" || (allow_http && scheme == "http");
    if !scheme_ok {
        return Err(if allow_http {
            "URL scheme must be http or https".into()
        } else {
            "URL scheme must be https (set RTDB_WEBHOOK_ALLOW_HTTP=true for http in dev)".into()
        });
    }
    let host = parsed
        .host_str()
        .ok_or_else(|| "URL must have a host".to_string())?;
    // Defense-in-depth on the textual hostname: reject known metadata-service
    // names even before DNS resolution. Cheap and stable; DNS could rebind.
    if matches!(
        host,
        "metadata.google.internal" | "metadata" | "169.254.169.254"
    ) {
        return Err(format!("host '{host}' is a known cloud-metadata endpoint"));
    }
    // Dev escape hatch: skip the IP-range denylist entirely. Lets the
    // integration tests point at `http://127.0.0.1:<port>/...` receivers.
    if allow_http {
        return Ok(None);
    }
    // IP literal? Check directly with no DNS round-trip.
    let ip_literal = match parsed.host() {
        Some(url::Host::Ipv4(ip)) => Some(IpAddr::V4(ip)),
        Some(url::Host::Ipv6(ip)) => Some(IpAddr::V6(ip)),
        Some(url::Host::Domain(_)) | None => host.parse::<IpAddr>().ok(),
    };
    if let Some(ip) = ip_literal {
        if is_blocked_ip(ip) {
            return Err(format!(
                "host IP {ip} is in a blocked range (private/loopback/metadata)"
            ));
        }
        return Ok(None);
    }
    // Only https reaches here (the allow_http branch returned above), so the
    // default is always known; the port merely completes the DNS lookup key and
    // never affects which addresses resolve.
    let port = parsed.port_or_known_default().unwrap_or(443);
    Ok(Some((host.to_string(), port)))
}

/// Enqueues one `webhook_deliveries` row per webhook matching any of `ops` on
/// the given connection — the transactional form. Inside `execute_txn` the
/// inserts join the write's Postgres transaction (the outbox guarantee:
/// delivery rows commit or roll back together with the documents). Errors
/// propagate: on the txn path the whole write rolls back.
///
/// Matching webhooks for a `(db, table, kind)` triple are those whose
/// `tbl IS NULL OR tbl = table` and whose `events` array is either exactly
/// `{*}` (all events) or contains the op's lowercase kind name. All enabled
/// webhooks for `db` are loaded with ONE query up front (the pre-ENH-047
/// per-op SELECT ran one round trip per op inside the committer turn) and
/// matched in memory with identical semantics. The payload is a
/// [`WebhookPayload`] serialized to JSONB.
pub async fn enqueue_for_ops_on(
    conn: &mut sqlx::PgConnection,
    db: &str,
    owner: Option<&str>,
    source: &'static str,
    ops: &[DocOp],
) -> Result<(), RtDbError> {
    if ops.is_empty() {
        return Ok(());
    }
    // One query for every enabled webhook of this db, matched in memory below.
    // `tbl IS NULL` = all tables; `events = '{*}'` = the literal single-element
    // wildcard array; `enabled` excludes paused webhooks so they produce no
    // deliveries while retaining their config.
    let webhooks: Vec<(i64, Option<String>, Vec<String>)> = sqlx::query_as(
        "SELECT id, tbl, events FROM rtdb.webhooks \
         WHERE db = $1 AND enabled",
    )
    .bind(db)
    .fetch_all(&mut *conn)
    .await?;
    if webhooks.is_empty() {
        return Ok(());
    }
    let matches_for =
        |webhooks: &[(i64, Option<String>, Vec<String>)], table: &str, kind: &str| -> Vec<i64> {
            webhooks
                .iter()
                .filter(|(_, tbl, events)| {
                    tbl.as_deref().is_none_or(|t| t == table)
                        && events.iter().any(|e| e == "*" || e == kind)
                })
                .map(|(id, _, _)| *id)
                .collect()
        };
    let ts = now_ms();
    let owner = owner.map(|s| s.to_string());
    // Ops sharing a (webhook, payload) would double-POST; group per op instead
    // so every op produces its own delivery rows exactly as before.
    for op in ops {
        let kind = op_kind_name(op.kind);
        let matches = matches_for(&webhooks, &op.table, kind);
        if matches.is_empty() {
            continue;
        }
        let payload = serde_json::to_value(&WebhookPayload {
            db: db.to_string(),
            table: op.table.clone(),
            doc_id: op.id.clone(),
            kind: kind.to_string(),
            ts,
            owner: owner.clone(),
            source,
        })
        .map_err(|e| {
            tracing::error!(error = %e, "failed to encode webhook payload");
            RtDbError::internal("failed to encode webhook payload")
        })?;
        let mut builder = sqlx::QueryBuilder::<sqlx::Postgres>::new(
            "INSERT INTO rtdb.webhook_deliveries \
             (webhook_id, payload, attempts, next_attempt, status) ",
        );
        builder.push_values(matches, |mut b, webhook_id| {
            b.push_bind(webhook_id)
                .push_bind(payload.clone())
                .push_bind(0_i32)
                .push_bind(ts)
                .push_bind("pending");
        });
        builder.build().execute(&mut *conn).await?;
    }
    Ok(())
}

/// Pool form of [`enqueue_for_ops_on`] for non-committer callers: acquires a
/// connection and delegates. Best-effort by contract — callers (the
/// committer tap) log a warning on `Err` and continue, so a delivery-table
/// hiccup never fails an already-committed durable mutation.
pub async fn enqueue_for_ops(
    pool: &PgPool,
    db: &str,
    owner: Option<&str>,
    source: &'static str,
    ops: &[DocOp],
) -> Result<(), RtDbError> {
    let mut conn = pool.acquire().await?;
    enqueue_for_ops_on(&mut conn, db, owner, source, ops).await
}

/// One due delivery as selected by [`Dispatcher::dispatch`]. Carries the
/// webhook's current secret plus its rotation state (`previous_secret` and
/// `rotated_at`, IMP-039) so each attempt can sign with both during the
/// overlap window.
type DueRow = (
    i64,
    i64,
    String,
    Option<String>,
    Option<String>,
    Option<i64>,
    serde_json::Value,
    i32,
    Option<bool>,
);

/// Releases a webhook's in-flight mark and concurrency slot when its delivery
/// task ends, including on panic.
struct InFlightGuard {
    webhooks: Arc<Mutex<HashSet<i64>>>,
    webhook_id: i64,
    _permit: OwnedSemaphorePermit,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.webhooks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.webhook_id);
    }
}

/// Selects due deliveries and POSTs them with one task per webhook. A task
/// delivers its webhook's rows one after another in delivery-id (commit)
/// order — never `next_attempt` order, which after a retry bump puts the head
/// last and would let followers overtake it (RT-133) — while webhooks run
/// concurrently (bounded by [`DELIVERY_CONCURRENCY`]). A tick never waits on a delivery: a hung
/// receiver holds only its own webhook's task, and a webhook with a task still
/// running is skipped until that task finishes.
///
/// Selection is round-robin over webhooks (every webhook's oldest row before
/// any webhook's second, RT-220), and [`HEALTHY_RESERVED`] permits are kept from
/// webhooks whose last attempt failed (RT-223). The outcome is stored in
/// `rtdb.webhooks.last_attempt_ok`, so it survives a restart. A never-attempted
/// webhook shows no sign of hanging and may use the reserve down to
/// [`PROVEN_FLOOR`].
///
/// Two round-4 bounds keep one bad webhook from starving the pool (RT-130):
/// each task holds its permit across at most [`DRAIN_ROWS_PER_WEBHOOK`] rows,
/// and a failed attempt ends the task — the webhook's head row enters retry
/// backoff and the head-of-line clause in the selection query then blocks the
/// webhook's remaining rows until the retry resolves.
struct Dispatcher {
    pool: PgPool,
    client: reqwest::Client,
    allow_http: bool,
    overlap_ms: i64,
    in_flight: Arc<Mutex<HashSet<i64>>>,
    permits: Arc<Semaphore>,
    reserved: Arc<Semaphore>,
    /// Signalled when a clean batch leaves work that need not wait for the next
    /// poll (RT-228).
    redispatch: Arc<Notify>,
}

impl Dispatcher {
    fn new(pool: PgPool, client: reqwest::Client, allow_http: bool) -> Self {
        Self {
            pool,
            client,
            allow_http,
            overlap_ms: secret_overlap_ms(),
            in_flight: Arc::new(Mutex::new(HashSet::new())),
            permits: Arc::new(Semaphore::new(DELIVERY_CONCURRENCY - HEALTHY_RESERVED)),
            reserved: Arc::new(Semaphore::new(HEALTHY_RESERVED)),
            redispatch: Arc::new(Notify::new()),
        }
    }

    /// Spawns one task per webhook that has due rows and returns the task
    /// handles. Rows of a paused webhook are not selected, so they stay
    /// pending until it is re-enabled.
    ///
    /// The selection is head-of-line per webhook (RT-133): a webhook with any
    /// undelivered row whose `next_attempt` is still in the future — i.e. one
    /// whose head is retrying with backoff — is not selected at all, so its
    /// later events cannot overtake the retrying head while it backs off. When
    /// the retry comes due the head's `next_attempt` is the webhook's largest,
    /// so the group is ordered — and the per-webhook ROW_NUMBER cap counted —
    /// by delivery id (commit order); ordering by `next_attempt` there would
    /// deliver the followers before the retried head at exactly that tick.
    /// The per-webhook row cap bounds each task's permit hold (RT-130).
    async fn dispatch(&self, only: Option<&[i64]>) -> Result<Vec<JoinHandle<()>>, RtDbError> {
        let busy: Vec<i64> = self
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .copied()
            .collect();
        let rows: Vec<DueRow> = sqlx::query_as(
            "WITH blocked(webhook_id) AS (                  SELECT DISTINCT webhook_id FROM rtdb.webhook_deliveries                  WHERE status IN ('pending', 'retrying') AND next_attempt > $1              ),              candidates AS (                  SELECT d.id, d.webhook_id, d.next_attempt,                         w.url, w.secret, w.previous_secret, w.rotated_at,                         d.payload, d.attempts, w.last_attempt_ok,                         ROW_NUMBER() OVER (PARTITION BY d.webhook_id                             ORDER BY d.id) AS rn                  FROM rtdb.webhook_deliveries d                  JOIN rtdb.webhooks w ON w.id = d.webhook_id                  WHERE d.status IN ('pending', 'retrying') AND d.next_attempt <= $1                    AND w.enabled AND d.webhook_id <> ALL($3)                    AND ($4::bigint[] IS NULL OR d.webhook_id = ANY($4))                    AND d.webhook_id NOT IN (SELECT webhook_id FROM blocked)              )              SELECT id, webhook_id, url, secret, previous_secret, rotated_at, payload, attempts,                     last_attempt_ok              FROM candidates              WHERE rn <= $5              ORDER BY rn,                  CASE WHEN last_attempt_ok THEN 0 WHEN last_attempt_ok IS NULL THEN 1 ELSE 2 END,                  id              LIMIT $2",
        )
        .bind(now_ms())
        .bind(DRAIN_BATCH)
        .bind(&busy)
        .bind(only)
        .bind(DRAIN_ROWS_PER_WEBHOOK)
        .fetch_all(&self.pool)
        .await?;
        let saturated = Arc::new(AtomicBool::new(rows.len() as i64 == DRAIN_BATCH));

        let mut by_webhook: Vec<(i64, Vec<DueRow>)> = Vec::new();
        for row in rows {
            match by_webhook.iter().position(|(id, _)| *id == row.1) {
                Some(i) => by_webhook[i].1.push(row),
                None => by_webhook.push((row.1, vec![row])),
            }
        }

        let mut handles = Vec::with_capacity(by_webhook.len());
        for (webhook_id, group) in by_webhook {
            let may_reserve = match group.first().and_then(|row| row.8) {
                Some(ok) => ok,
                None => self.reserved.available_permits() > PROVEN_FLOOR,
            };
            let reserved = may_reserve
                .then(|| self.reserved.clone().try_acquire_owned().ok())
                .flatten();
            let Some(permit) = reserved.or_else(|| self.permits.clone().try_acquire_owned().ok())
            else {
                // A later webhook may still qualify for a reserved permit.
                saturated.store(true, Ordering::Relaxed);
                continue;
            };
            self.in_flight
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(webhook_id);
            let guard = InFlightGuard {
                webhooks: self.in_flight.clone(),
                webhook_id,
                _permit: permit,
            };
            let pool = self.pool.clone();
            let client = self.client.clone();
            let allow_http = self.allow_http;
            let overlap_ms = self.overlap_ms;
            let redispatch = self.redispatch.clone();
            let saturated = saturated.clone();
            handles.push(tokio::spawn(async move {
                let full = group.len() as i64 >= DRAIN_ROWS_PER_WEBHOOK;
                let mut clean = true;
                for (n, mut row) in group.into_iter().enumerate() {
                    // Rows after the first were selected before earlier ones
                    // finished: a pause, URL edit or secret rotation must
                    // reach them too (RT-227).
                    if n > 0 && !refresh_target(&pool, &mut row).await {
                        clean = false;
                        break;
                    }
                    let ok = deliver_one(&pool, &client, allow_http, overlap_ms, row).await;
                    record_attempt(&pool, webhook_id, ok).await;
                    if !ok {
                        // The failed attempt's retry backoff now blocks this
                        // webhook's remaining rows via the head-of-line
                        // clause (RT-133): stopping here keeps later events
                        // from overtaking the retrying head.
                        clean = false;
                        break;
                    }
                }
                // Release before signalling, so the redispatch sees this
                // webhook as free.
                drop(guard);
                if clean && (full || saturated.load(Ordering::Relaxed)) {
                    redispatch.notify_one();
                }
            }));
        }
        Ok(handles)
    }
}

/// Stores the outcome of a webhook's latest attempt (RT-223). Writes only on a
/// change. Best-effort: a failure costs reserved-permit eligibility, not the
/// delivery.
async fn record_attempt(pool: &PgPool, webhook_id: i64, ok: bool) {
    if let Err(err) = sqlx::query(
        "UPDATE rtdb.webhooks SET last_attempt_ok = $2 \
         WHERE id = $1 AND last_attempt_ok IS DISTINCT FROM $2",
    )
    .bind(webhook_id)
    .bind(ok)
    .execute(pool)
    .await
    {
        tracing::warn!(webhook_id, error = %err, "webhook: record attempt failed");
    }
}

/// Re-reads the webhook's URL and secrets into `row`. Returns `false` when the
/// webhook is paused or gone, or cannot be read: the row then stays queued.
async fn refresh_target(pool: &PgPool, row: &mut DueRow) -> bool {
    type Target = (String, Option<String>, Option<String>, Option<i64>);
    let target: Result<Option<Target>, sqlx::Error> = sqlx::query_as(
        "SELECT url, secret, previous_secret, rotated_at FROM rtdb.webhooks \
         WHERE id = $1 AND enabled",
    )
    .bind(row.1)
    .fetch_optional(pool)
    .await;
    match target {
        Ok(Some((url, secret, previous_secret, rotated_at))) => {
            row.2 = url;
            row.3 = secret;
            row.4 = previous_secret;
            row.5 = rotated_at;
            true
        }
        Ok(None) => false,
        Err(err) => {
            tracing::warn!(webhook_id = row.1, error = %err, "webhook: re-read target failed");
            false
        }
    }
}

/// POSTs one delivery with an `X-Rtdb-Signature` header (SEC-115) and a stable
/// `X-Rtdb-Delivery-Id` header (the outbox row id, constant across retries so a
/// receiver can dedupe), then updates the row to `delivered` (2xx) or bumps
/// `attempts`/`last_error` and sets either `retrying` (under the ceiling for
/// that failure, [`MAX_ATTEMPTS`] or [`MAX_ATTEMPTS_TRANSIENT`]) or `failed`. Best-effort: an update failure is logged so one
/// bad row cannot stall the outbox.
///
/// Returns `false` when the row was left `retrying` — the caller (the
/// dispatcher's per-webhook task) stops that webhook's batch so later events
/// cannot overtake the retrying head (RT-133). A `delivered` or terminal
/// `failed` outcome returns `true` and later rows proceed.
///
/// The stored URL is re-checked against the SSRF policy first: turning
/// `RTDB_WEBHOOK_ALLOW_HTTP` off must also stop webhooks registered while it
/// was on, and the connect-time resolver never sees IP-literal hosts. A URL that
/// fails the check is marked `failed` without any request being made.
///
/// The body is serialized ONCE and the same bytes are both POSTed and
/// HMAC'd, so the receiver can recompute the tag over exactly the bytes it
/// received with no normalization ambiguity.
///
/// Signing (IMP-039): within `overlap_ms` of a `rotateSecret` edit the header
/// carries the new secret's `v1=` tag first and the previous secret's second —
/// `t=<ts>,v1=<new>,v1=<old>` — so a receiver mid-rotation verifies against
/// either key. After the window only the new tag is sent.
async fn deliver_one(
    pool: &PgPool,
    client: &reqwest::Client,
    allow_http: bool,
    overlap_ms: i64,
    row: DueRow,
) -> bool {
    let (id, _webhook_id, url, secret, previous_secret, rotated_at, payload, attempts, _) = row;
    if let Err(reason) = check_webhook_url(&url, allow_http) {
        mark_failed(
            pool,
            id,
            attempts,
            truncate_error(&format!("delivery blocked: {reason}")),
        )
        .await;
        return true;
    }
    // Serialize once; these exact bytes are both sent and signed.
    let body_bytes = match serde_json::to_vec(&payload) {
        Ok(b) => b,
        Err(err) => {
            let msg = truncate_error(&format!("encode payload: {err}"));
            mark_retry(pool, id, attempts, MAX_ATTEMPTS, msg).await;
            return false;
        }
    };
    let ts = now_ms();
    let mut req = client
        .post(&url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .header("X-Rtdb-Delivery-Id", id.to_string())
        .body(body_bytes.clone());
    match secret.as_deref() {
        Some(s) if !s.is_empty() => {
            let mut sig = format!("t={ts},v1={}", compute_signature(s, ts, &body_bytes));
            // Rotation overlap: append the previous secret's tag while the
            // window is open, so both keys verify for the same bytes and ts.
            if overlap_ms > 0
                && let (Some(prev), Some(rotated)) = (previous_secret.as_deref(), rotated_at)
                && !prev.is_empty()
                && now_ms().saturating_sub(rotated) <= overlap_ms
            {
                sig.push_str(",v1=");
                sig.push_str(&compute_signature(prev, ts, &body_bytes));
            }
            req = req.header("X-Rtdb-Signature", sig);
        }
        // Should not happen after boot backfill, but degrade gracefully:
        // deliver unsigned rather than drop the event. Receivers that
        // require a signature will reject; the row retries and surfaces.
        _ => tracing::warn!(
            delivery_id = id,
            "webhook delivery skipped signature: webhook has no secret"
        ),
    }
    let outcome = match req.send().await {
        Ok(resp) if resp.status().is_success() => true,
        Ok(resp) => {
            let status = resp.status();
            let ceiling = if status.is_server_error()
                || status == reqwest::StatusCode::REQUEST_TIMEOUT
                || status == reqwest::StatusCode::TOO_MANY_REQUESTS
            {
                MAX_ATTEMPTS_TRANSIENT
            } else {
                MAX_ATTEMPTS
            };
            mark_retry(
                pool,
                id,
                attempts,
                ceiling,
                truncate_error(&format!("HTTP {}", resp.status().as_u16())),
            )
            .await;
            false
        }
        Err(err) => {
            mark_retry(
                pool,
                id,
                attempts,
                MAX_ATTEMPTS_TRANSIENT,
                truncate_error(&format!("request error: {err}")),
            )
            .await;
            false
        }
    };
    if outcome
        && let Err(err) = sqlx::query(
            "UPDATE rtdb.webhook_deliveries \
             SET status = 'delivered', last_error = NULL, next_attempt = $2 \
             WHERE id = $1",
        )
        .bind(id)
        .bind(now_ms())
        .execute(pool)
        .await
    {
        tracing::warn!(delivery_id = id, error = %err, "webhook: mark delivered failed");
    }
    outcome
}

/// Marks a delivery `failed` immediately (no retry: the target can never become
/// valid without an operator edit, after which `redeliver` re-pends the row).
async fn mark_failed(pool: &PgPool, id: i64, attempts: i32, last_error: String) {
    if let Err(err) = sqlx::query(
        "UPDATE rtdb.webhook_deliveries \
         SET attempts = $2, status = 'failed', last_error = $3, next_attempt = $4 \
         WHERE id = $1",
    )
    .bind(id)
    .bind(attempts + 1)
    .bind(&last_error)
    .bind(now_ms())
    .execute(pool)
    .await
    {
        tracing::warn!(delivery_id = id, error = %err, "webhook: mark failed failed");
    }
}

/// Bumps `attempts`, computes backoff, and sets the row to `retrying` (under
/// `ceiling`) or `failed` (at or past it). Best-effort: a DB error here
/// is logged and swallowed so a single bad update cannot stall the outbox loop.
/// `raw_error` should already be truncated by the caller (the encode-failure
/// path passes a truncated message; so does the send/HTTP-error path).
async fn mark_retry(pool: &PgPool, id: i64, attempts: i32, ceiling: i32, last_error: String) {
    let new_attempts = attempts + 1;
    let status = if new_attempts >= ceiling {
        "failed"
    } else {
        "retrying"
    };
    let next_attempt = now_ms() + backoff_ms(new_attempts);
    if let Err(err) = sqlx::query(
        "UPDATE rtdb.webhook_deliveries \
         SET attempts = $2, status = $3, next_attempt = $4, last_error = $5 \
         WHERE id = $1",
    )
    .bind(id)
    .bind(new_attempts)
    .bind(status)
    .bind(next_attempt)
    .bind(&last_error)
    .execute(pool)
    .await
    {
        tracing::warn!(delivery_id = id, error = %err, "webhook: mark retry failed");
    }
}

/// One drain pass with a freshly-built HTTP client: dispatches every due
/// delivery and waits for them all. Exposed for tests so the full enqueue →
/// drain → receiver round-trip can be exercised without running the infinite
/// worker loop. `allow_http` mirrors `Config::webhook_allow_http`. The client is
/// built with `redirect(Policy::none())` so a 3xx response is surfaced as the
/// delivery's terminal status instead of being followed — a redirect to an
/// internal host is the SSRF bypass vector (SEC-001).
pub async fn drain_once(pool: &PgPool, allow_http: bool) -> Result<usize, RtDbError> {
    let dispatcher = Dispatcher::new(pool.clone(), build_delivery_client()?, allow_http);
    let handles = dispatcher.dispatch(None).await?;
    join_deliveries(handles).await
}

/// Waits for every spawned delivery task and returns how many there were.
async fn join_deliveries(handles: Vec<JoinHandle<()>>) -> Result<usize, RtDbError> {
    let count = handles.len();
    for handle in handles {
        if let Err(err) = handle.await {
            tracing::warn!(error = %err, "webhook delivery task failed");
        }
    }
    Ok(count)
}

/// Test support: a [`drain_once`] pass restricted to the outbox rows of
/// `webhook_ids`. nextest runs every test in its own process against one shared
/// Postgres, so an unscoped drain would deliver (or, with `allow_http` off,
/// fail) other tests' rows and wait out their slow receivers. A test drains
/// only the webhooks it created.
#[cfg(any(test, feature = "test-support"))]
pub async fn drain_once_for(
    pool: &PgPool,
    allow_http: bool,
    webhook_ids: &[i64],
) -> Result<usize, RtDbError> {
    let dispatcher = Dispatcher::new(pool.clone(), build_delivery_client()?, allow_http);
    let handles = dispatcher.dispatch(Some(webhook_ids)).await?;
    join_deliveries(handles).await
}

/// Test support: a delivery dispatcher that persists across ticks, so a test
/// can run a second dispatch while a previous tick's task is still mid-POST —
/// the production worker's shape (`run_delivery_worker_with` keeps one
/// dispatcher for the process lifetime). The per-call helpers
/// ([`drain_once_for`]) build a fresh dispatcher every call and cannot
/// exercise the in-flight exclusion between ticks.
#[cfg(any(test, feature = "test-support"))]
pub struct TestDispatcher {
    dispatcher: Dispatcher,
}

#[cfg(any(test, feature = "test-support"))]
impl TestDispatcher {
    pub fn new(pool: &PgPool, allow_http: bool) -> Result<Self, RtDbError> {
        Ok(Self {
            dispatcher: Dispatcher::new(pool.clone(), build_delivery_client()?, allow_http),
        })
    }

    /// Runs one dispatch tick for `only` and returns the spawned per-webhook
    /// task handles WITHOUT awaiting them, so the caller can run another tick
    /// while these are mid-flight and join them afterwards.
    pub async fn tick(&self, only: &[i64]) -> Result<Vec<JoinHandle<()>>, RtDbError> {
        self.dispatcher.dispatch(Some(only)).await
    }

    /// Resolves once a finished task has asked for an immediate redispatch.
    pub async fn redispatch_requested(&self) {
        self.dispatcher.redispatch.notified().await;
    }
}

/// Test support: runs the delivery path for one row without the due-row
/// selection of [`drain_once`]. Every test process drains the shared outbox,
/// so a test of the delivery-time URL policy needs a row that no other process
/// selects and a direct call into the single-row delivery.
#[cfg(any(test, feature = "test-support"))]
pub async fn deliver_row_for_test(
    pool: &PgPool,
    allow_http: bool,
    delivery_id: i64,
) -> Result<(), RtDbError> {
    deliver_row_with_overlap_for_test(pool, allow_http, delivery_id, secret_overlap_ms()).await
}

/// Test support: [`deliver_row_for_test`] with an explicit rotation-overlap
/// window, so a test can exercise both the in-window (two signature tags) and
/// expired-window (new tag only) paths without touching process env.
#[cfg(any(test, feature = "test-support"))]
pub async fn deliver_row_with_overlap_for_test(
    pool: &PgPool,
    allow_http: bool,
    delivery_id: i64,
    overlap_ms: i64,
) -> Result<(), RtDbError> {
    let row: DueRow = sqlx::query_as(
        "SELECT d.id, d.webhook_id, w.url, w.secret, w.previous_secret, w.rotated_at, d.payload, d.attempts, \
                w.last_attempt_ok \
         FROM rtdb.webhook_deliveries d \
         JOIN rtdb.webhooks w ON w.id = d.webhook_id \
         WHERE d.id = $1",
    )
    .bind(delivery_id)
    .fetch_one(pool)
    .await?;
    deliver_one(pool, &build_delivery_client()?, allow_http, overlap_ms, row).await;
    Ok(())
}

/// Builds the webhook-delivery `reqwest::Client`: bounded timeout, **no
/// redirect-following**, and a custom DNS resolver that re-runs the SSRF
/// denylist at connect time. A redirect to an internal host is the SSRF bypass
/// vector — the registration validator ([`validate_webhook_url`]) vets the
/// registered URL, but a benign-on-registration URL that later returns 3xx to
/// `169.254.169.254` would still exfiltrate payloads. Surfacing 3xx as the
/// delivery's `last_error` (via the `Ok(resp) if resp.status().is_success()`
/// arm) closes that path without a per-redirect denylist (SEC-001). The
/// [`WebhookDnsResolver`] closes the SEC-114 residual: reqwest no longer does
/// an independent unvetted resolution at connect time. Proxy variables are
/// ignored: a proxy resolves the target itself, past that resolver.
fn build_delivery_client() -> Result<reqwest::Client, RtDbError> {
    reqwest::Client::builder()
        .timeout(DELIVERY_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .dns_resolver(Arc::new(WebhookDnsResolver))
        .no_proxy()
        .build()
        .map_err(|e| {
            tracing::error!(error = %e, "failed to build webhook HTTP client");
            RtDbError::internal("failed to build webhook HTTP client")
        })
}

/// Deletes delivered rows older than `retention_ms` and failed rows older
/// than `failed_retention_ms` (ages measured on `next_attempt`, the row's
/// last state transition). Undelivered (`pending`/`retrying`) rows are never
/// pruned — the outbox guarantee would be broken otherwise. Returns the
/// number of rows removed. IMP-038: bounds `rtdb.webhook_deliveries`, which
/// previously grew one row per event per webhook forever. Called by the
/// delivery worker every retention sweep interval; exposed pub for
/// operators/tests to run the sweep directly.
pub async fn prune_delivered_deliveries(
    pool: &PgPool,
    retention_ms: i64,
    failed_retention_ms: i64,
) -> Result<u64, RtDbError> {
    let now = now_ms();
    let res = sqlx::query(
        "DELETE FROM rtdb.webhook_deliveries          WHERE (status = 'delivered' AND next_attempt < $1 - $2)             OR (status = 'failed' AND next_attempt < $1 - $3)",
    )
    .bind(now)
    .bind(retention_ms)
    .bind(failed_retention_ms)
    .execute(pool)
    .await?;
    Ok(res.rows_affected())
}

/// The delivery worker loop: dispatch due deliveries, sleep
/// `WORKER_POLL_INTERVAL`, repeat. Deliveries run in spawned tasks, so a tick
/// never waits on a slow receiver. Never panics — every dispatch error is logged
/// and the loop continues, so a transient DB or network blip does not kill the
/// worker. Runs until the process exits (the task is `tokio::spawn`ed at boot
/// when webhooks are enabled). `allow_http` is `Config::webhook_allow_http`.
pub async fn run_delivery_worker_with(pool: PgPool, allow_http: bool) {
    delivery_loop(pool, allow_http, None, None).await;
}

/// Test support: [`run_delivery_worker_with`] limited to `webhook_ids`. Test
/// processes share the outbox.
#[cfg(any(test, feature = "test-support"))]
pub async fn run_delivery_worker_for(pool: PgPool, allow_http: bool, webhook_ids: Vec<i64>) {
    delivery_loop(pool, allow_http, None, Some(webhook_ids)).await;
}

/// The `RTDB_MULTI_INSTANCE` form of [`run_delivery_worker_with`] (RT-224):
/// only the replica holding the [`DeliveryLease`] dispatches, so each row is
/// delivered by one replica. The others take over when the holder's session
/// ends.
pub async fn run_leased_delivery_worker(pool: PgPool, allow_http: bool) {
    let lease = DeliveryLease::new(delivery_lease_key());
    delivery_loop(pool, allow_http, Some(lease), None).await;
}

/// Advisory-lock key of the delivery lease (advisory locks are already scoped
/// to one Postgres database).
fn delivery_lease_key() -> i64 {
    let hex = crate::db::sha256_hex("rtdb-webhook-delivery\0");
    u64::from_str_radix(&hex[..16], 16).unwrap_or(0) as i64
}

/// Bound on each round trip of the lease connection.
const LEASE_TIMEOUT: Duration = Duration::from_secs(5);

/// A session advisory lock on a dedicated connection. Dropping it closes the
/// session, which releases the lock.
pub struct DeliveryLease {
    key: i64,
    conn: Option<PgConnection>,
    held: bool,
}

impl DeliveryLease {
    pub fn new(key: i64) -> Self {
        Self {
            key,
            conn: None,
            held: false,
        }
    }

    /// Whether this process holds the lock now, taking it if it is free. Any
    /// connection error gives the lease up until a later call.
    pub async fn acquire_or_verify(&mut self, options: &PgConnectOptions) -> bool {
        match tokio::time::timeout(LEASE_TIMEOUT, self.probe(options)).await {
            Ok(Ok(held)) => held,
            Ok(Err(err)) => {
                tracing::warn!(error = %err, "webhook delivery lease probe failed");
                self.conn = None;
                self.held = false;
                false
            }
            Err(_) => {
                tracing::warn!("webhook delivery lease probe timed out");
                self.conn = None;
                self.held = false;
                false
            }
        }
    }

    async fn probe(&mut self, options: &PgConnectOptions) -> Result<bool, sqlx::Error> {
        if self.conn.is_none() {
            self.held = false;
        }
        let conn = match &mut self.conn {
            Some(conn) => conn,
            None => {
                let mut conn = PgConnection::connect_with(options).await?;
                crate::db::bound_dead_peer(&mut conn).await;
                self.conn.insert(conn)
            }
        };
        if self.held {
            // The lock lives as long as the session does; never re-take it
            // (session advisory locks stack).
            conn.ping().await?;
        } else {
            self.held = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
                .bind(self.key)
                .fetch_one(conn)
                .await?;
        }
        Ok(self.held)
    }
}

async fn delivery_loop(
    pool: PgPool,
    allow_http: bool,
    mut lease: Option<DeliveryLease>,
    only: Option<Vec<i64>>,
) {
    let client = match build_delivery_client() {
        Ok(c) => c,
        Err(err) => {
            tracing::error!(error = %err, "webhook worker: failed to build HTTP client; worker exiting");
            return;
        }
    };
    let dispatcher = Dispatcher::new(pool.clone(), client, allow_http);
    // IMP-038: prune terminal rows on a slow clock. `0` disables the sweep.
    let retention_ms = delivery_retention_ms();
    let mut last_sweep = tokio::time::Instant::now();
    loop {
        if let Some(lease) = lease.as_mut()
            && !lease.acquire_or_verify(&pool.connect_options()).await
        {
            tokio::time::sleep(WORKER_POLL_INTERVAL).await;
            continue;
        }
        if let Err(err) = dispatcher.dispatch(only.as_deref()).await {
            tracing::warn!(error = %err, "webhook delivery drain failed");
        }
        if retention_ms > 0 && last_sweep.elapsed() >= RETENTION_SWEEP_INTERVAL {
            match prune_delivered_deliveries(&pool, retention_ms, FAILED_DELIVERY_RETENTION_MS)
                .await
            {
                Ok(n) if n > 0 => {
                    tracing::debug!(pruned = n, "webhook: retention sweep")
                }
                Ok(_) => {}
                Err(err) => {
                    tracing::warn!(error = %err, "webhook: retention sweep failed")
                }
            }
            last_sweep = tokio::time::Instant::now();
        }
        tokio::select! {
            () = tokio::time::sleep(WORKER_POLL_INTERVAL) => {}
            () = dispatcher.redispatch.notified() => {}
        }
    }
}

/// [`run_delivery_worker_with`] reading `RTDB_WEBHOOK_ALLOW_HTTP` from the
/// environment with `Config::from_env`'s spellings (`true`/`1`/`yes`); anything
/// else, including unset, is the strict production posture.
pub async fn run_delivery_worker(pool: PgPool) {
    let allow_http = std::env::var("RTDB_WEBHOOK_ALLOW_HTTP")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "true" | "1" | "yes"))
        .unwrap_or(false);
    run_delivery_worker_with(pool, allow_http).await;
}

/// Lists webhooks registered for `db`, ordered by id. Called by
/// `GET /admin/db/{db}/webhooks`.
pub async fn list_webhooks(pool: &PgPool, db: &str) -> Result<Vec<Webhook>, RtDbError> {
    type Row = (
        i64,
        String,
        Option<String>,
        String,
        Vec<String>,
        i64,
        bool,
        Option<String>,
    );
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT id, db, tbl, url, events, created_at, enabled, secret \
         FROM rtdb.webhooks WHERE db = $1 ORDER BY id",
    )
    .bind(db)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(
            |(id, db, tbl, url, events, created_at, enabled, secret)| Webhook {
                id,
                db,
                tbl,
                url,
                events,
                created_at,
                enabled,
                secret,
            },
        )
        .collect())
}

/// Normalizes a webhook's `events` list (RT-135): any list containing `*`
/// collapses to the single-element wildcard `["*"]` so a mixed `*` list
/// means "all events" instead of silently dropping every non-listed kind, and
/// the remaining lists are de-duplicated preserving order. The output is a
/// subset of the input, so the admin handler's closed-set validation that runs
/// before this stays valid.
fn normalize_events(events: &[String]) -> Vec<String> {
    if events.iter().any(|e| e == "*") {
        return vec!["*".to_string()];
    }
    let mut out: Vec<String> = Vec::with_capacity(events.len());
    for e in events {
        if !out.contains(e) {
            out.push(e.clone());
        }
    }
    out
}

/// Inserts a webhook for `db` and returns the stored row. `tbl = None` means
/// all tables; `events` is stored verbatim (use `["*"]` for all events).
/// `enabled = false` registers the webhook paused (no deliveries until flipped
/// back on). `events` is normalized (wildcard collapsed, deduped) before storage. A
/// 256-bit `secret` is generated server-side (never client-supplied)
/// and used to sign each delivery; it is returned here so the admin response
/// can surface it to the operator. Called by `POST /admin/db/{db}/webhooks`.
pub async fn create_webhook(
    pool: &PgPool,
    db: &str,
    tbl: Option<&str>,
    url: &str,
    events: &[String],
    enabled: bool,
) -> Result<Webhook, RtDbError> {
    type Row = (
        i64,
        String,
        Option<String>,
        String,
        Vec<String>,
        i64,
        bool,
        Option<String>,
    );
    let events = normalize_events(events);
    let secret = generate_secret();
    let row: Row = sqlx::query_as(
        "INSERT INTO rtdb.webhooks (db, tbl, url, events, created_at, enabled, secret) \
         VALUES ($1, $2, $3, $4, $5, $6, $7) \
         RETURNING id, db, tbl, url, events, created_at, enabled, secret",
    )
    .bind(db)
    .bind(tbl)
    .bind(url)
    .bind(events)
    .bind(now_ms())
    .bind(enabled)
    .bind(&secret)
    .fetch_one(pool)
    .await?;
    Ok(Webhook {
        id: row.0,
        db: row.1,
        tbl: row.2,
        url: row.3,
        events: row.4,
        created_at: row.5,
        enabled: row.6,
        secret: row.7,
    })
}

/// Deletes webhook `id` scoped to `db` (cascading its deliveries via the FK).
/// Returns true if a row was removed. The `db` scope is defense-in-depth — all
/// callers are server-wide admins today — matching `edit_webhook`'s `id AND db`
/// pattern so a future less-privileged caller can't delete another database's
/// webhook by guessing its numeric id (SEC-134). Called by
/// `DELETE /admin/db/{db}/webhooks/{id}`.
pub async fn delete_webhook(pool: &PgPool, id: i64, db: &str) -> Result<bool, RtDbError> {
    let res = sqlx::query("DELETE FROM rtdb.webhooks WHERE id = $1 AND db = $2")
        .bind(id)
        .bind(db)
        .execute(pool)
        .await?;
    Ok(res.rows_affected() > 0)
}

/// One delivery row from the `rtdb.webhook_deliveries` outbox. The wire shape is
/// camelCase (`nextAttempt`/`lastError`); `payload` is the raw JSONB body queued
/// at enqueue time, passed through verbatim so an operator can inspect the exact
/// event the worker will/did POST.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveryRow {
    pub id: i64,
    pub attempts: i32,
    pub status: String,
    pub next_attempt: i64,
    pub last_error: Option<String>,
    pub payload: serde_json::Value,
}

/// The partial-update fields accepted by `edit_webhook`, bundled so the
/// function stays under clippy's argument-count threshold. Each field is
/// itself "unchanged when `None`": `url`/`events`/`enabled` take `Some(value)`
/// to set, and `tbl` is a nested `Option<Option<&str>>` so the caller can
/// distinguish "leave the table filter alone" (`None`) from "set it to
/// all-tables" (`Some(None)`) from "set it to this table" (`Some(Some(t))`.
/// `rotate_secret = true` generates a fresh server-side signing secret
/// (SEC-115); the secret value is never accepted from the client.
#[derive(Debug, Default, Clone, Copy)]
pub struct WebhookPatch<'a> {
    pub url: Option<&'a str>,
    pub tbl: Option<Option<&'a str>>,
    pub events: Option<&'a [String]>,
    pub enabled: Option<bool>,
    pub rotate_secret: bool,
}

/// Applies a partial update to webhook `id` scoped to `db`, returning the
/// updated row or `None` if no such `(id, db)` row exists. See `WebhookPatch`
/// for each field's semantics. When every field is `None`/`false` this
/// short-circuits to a plain SELECT — no empty-SET SQL is synthesized. Called
/// by `PUT /admin/db/{db}/webhooks/{id}`.
pub async fn edit_webhook(
    pool: &PgPool,
    id: i64,
    db: &str,
    patch: WebhookPatch<'_>,
) -> Result<Option<Webhook>, RtDbError> {
    let WebhookPatch {
        url,
        tbl,
        events,
        enabled,
        rotate_secret,
    } = patch;
    type Row = (
        i64,
        String,
        Option<String>,
        String,
        Vec<String>,
        i64,
        bool,
        Option<String>,
    );
    // No fields → just read the current row.
    if url.is_none() && tbl.is_none() && events.is_none() && enabled.is_none() && !rotate_secret {
        let row: Option<Row> = sqlx::query_as(
            "SELECT id, db, tbl, url, events, created_at, enabled, secret \
             FROM rtdb.webhooks WHERE id = $1 AND db = $2",
        )
        .bind(id)
        .bind(db)
        .fetch_optional(pool)
        .await?;
        return Ok(row.map(|r| Webhook {
            id: r.0,
            db: r.1,
            tbl: r.2,
            url: r.3,
            events: r.4,
            created_at: r.5,
            enabled: r.6,
            secret: r.7,
        }));
    }
    let mut q = sqlx::QueryBuilder::<sqlx::Postgres>::new("UPDATE rtdb.webhooks SET ");
    let mut need_comma = false;
    if let Some(u) = url {
        q.push("url = ");
        q.push_bind(u);
        need_comma = true;
    }
    if let Some(t) = tbl {
        if need_comma {
            q.push(", ");
        }
        q.push("tbl = ");
        q.push_bind(t);
        need_comma = true;
    }
    if let Some(ev) = events.map(normalize_events) {
        if need_comma {
            q.push(", ");
        }
        q.push("events = ");
        q.push_bind(ev);
        need_comma = true;
    }
    if let Some(en) = enabled {
        if need_comma {
            q.push(", ");
        }
        q.push("enabled = ");
        q.push_bind(en);
        need_comma = true;
    }
    if rotate_secret {
        if need_comma {
            q.push(", ");
        }
        // IMP-039: keep the outgoing secret and the rotation time so
        // deliveries carry both signatures for the overlap window; the SQL
        // reads the OLD value (`secret`) on the right-hand side, and
        // `previous_secret`/`rotated_at` are additive columns ensured by
        // `ensure_webhooks_tables`.
        q.push("secret = ");
        q.push_bind(generate_secret());
        q.push(", previous_secret = secret, rotated_at = ");
        q.push_bind(now_ms());
    }
    q.push(" WHERE id = ");
    q.push_bind(id);
    q.push(" AND db = ");
    q.push_bind(db);
    q.push(" RETURNING id, db, tbl, url, events, created_at, enabled, secret");
    // `build()` yields a `Query` whose rows decode as the raw `PgRow` (no tuple
    // indexing); `build_query_as::<Row>()` attaches the tuple decoder so
    // `fetch_optional` returns `Option<Row>` directly.
    let row: Option<Row> = q.build_query_as::<Row>().fetch_optional(pool).await?;
    Ok(row.map(|r| Webhook {
        id: r.0,
        db: r.1,
        tbl: r.2,
        url: r.3,
        events: r.4,
        created_at: r.5,
        enabled: r.6,
        secret: r.7,
    }))
}

/// Backfills `secret` for any webhooks with a NULL value (legacy rows from
/// before SEC-115). Called once at boot after `ensure_webhooks_tables` so every
/// webhook has a signing secret before the delivery worker ever drains. Each
/// generated secret is 256 bits via [`generate_secret`]. Best-effort: a per-row
/// UPDATE failure is logged and the row is skipped (it will deliver unsigned
/// until a later boot or a `rotateSecret` edit regenerates it).
pub async fn backfill_webhook_secrets(pool: &PgPool) -> Result<(), RtDbError> {
    let ids: Vec<(i64,)> =
        sqlx::query_as("SELECT id FROM rtdb.webhooks WHERE secret IS NULL ORDER BY id")
            .fetch_all(pool)
            .await?;
    for (id,) in ids {
        let secret = generate_secret();
        if let Err(err) = sqlx::query("UPDATE rtdb.webhooks SET secret = $2 WHERE id = $1")
            .bind(id)
            .bind(&secret)
            .execute(pool)
            .await
        {
            tracing::warn!(webhook_id = id, error = %err, "webhook: backfill secret failed");
        }
    }
    Ok(())
}

/// Reads delivery rows for `webhook_id` (which must belong to `db`) newest-first
/// (by `next_attempt DESC` then `id DESC` as a stable tie-breaker). `status`
/// filters when `Some`; `limit`/`offset` page. The `db` scope joins to
/// `rtdb.webhooks` (the deliveries table has no `db` column of its own) so a
/// delivery listing can't be reached by guessing another database's webhook id
/// (SEC-134) — the same `id AND db` guarantee `edit_webhook` provides. Called by
/// `GET /admin/db/{db}/webhooks/{id}/deliveries`.
pub async fn fetch_deliveries(
    pool: &PgPool,
    webhook_id: i64,
    db: &str,
    status: Option<&str>,
    limit: i64,
    offset: i64,
) -> Result<Vec<DeliveryRow>, RtDbError> {
    type Row = (i64, i32, String, i64, Option<String>, serde_json::Value);
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT d.id, d.attempts, d.status, d.next_attempt, d.last_error, d.payload \
         FROM rtdb.webhook_deliveries d \
         JOIN rtdb.webhooks w ON w.id = d.webhook_id \
         WHERE d.webhook_id = $1 AND w.db = $2 AND ($3::text IS NULL OR d.status = $3) \
         ORDER BY d.next_attempt DESC, d.id DESC \
         LIMIT $4 OFFSET $5",
    )
    .bind(webhook_id)
    .bind(db)
    .bind(status)
    .bind(limit)
    .bind(offset)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(
            |(id, attempts, status, next_attempt, last_error, payload)| DeliveryRow {
                id,
                attempts,
                status,
                next_attempt,
                last_error,
                payload,
            },
        )
        .collect())
}

/// Outcome of a single-delivery redeliver request. The reset is a single
/// conditional UPDATE, so two concurrent redelivers can never both win: the
/// first flips the row to `pending`, the second observes a non-terminal status
/// and gets `StillActive`.
#[derive(Debug)]
pub enum RedeliverOutcome {
    /// The row was `failed` (attempts exhausted) and has been reset to
    /// `pending`; carries the updated row.
    Reset(DeliveryRow),
    /// The delivery exists but is not failed (`pending`/`retrying`/`delivered`)
    /// — never reset (the handler maps this to a typed CONFLICT).
    StillActive,
    /// No delivery with this id under this (webhook, db) pair.
    Missing,
}

/// Re-enqueues a failed (attempts-exhausted) delivery for another attempt:
/// resets `attempts` to 0, `last_error` to NULL, and `next_attempt` to now with
/// `status = 'pending'` so the delivery worker picks it up on its next pass.
/// Only `failed` rows are reset — a `pending`/`retrying`/`delivered`
/// row yields [`RedeliverOutcome::StillActive`]. The `db` scope joins to
/// `rtdb.webhooks` the same way `fetch_deliveries` does (SEC-134). Called by
/// `POST /admin/db/{db}/webhooks/{id}/deliveries/{delivery_id}/redeliver`.
pub async fn redeliver_delivery(
    pool: &PgPool,
    webhook_id: i64,
    db: &str,
    delivery_id: i64,
) -> Result<RedeliverOutcome, RtDbError> {
    type Row = (i64, i32, String, i64, Option<String>, serde_json::Value);
    let row: Option<Row> = sqlx::query_as(
        "UPDATE rtdb.webhook_deliveries d \
         SET attempts = 0, status = 'pending', next_attempt = $1, last_error = NULL \
         FROM rtdb.webhooks w \
         WHERE d.webhook_id = w.id AND d.webhook_id = $2 AND d.id = $3 AND w.db = $4 \
           AND d.status = 'failed' \
         RETURNING d.id, d.attempts, d.status, d.next_attempt, d.last_error, d.payload",
    )
    .bind(now_ms())
    .bind(webhook_id)
    .bind(delivery_id)
    .bind(db)
    .fetch_optional(pool)
    .await?;
    if let Some((id, attempts, status, next_attempt, last_error, payload)) = row {
        return Ok(RedeliverOutcome::Reset(DeliveryRow {
            id,
            attempts,
            status,
            next_attempt,
            last_error,
            payload,
        }));
    }
    // No terminal row matched: either the delivery does not exist under this
    // (webhook, db) pair or it is still pending/retrying. Re-read the row to
    // distinguish the two for the caller (404 vs CONFLICT at the handler).
    let exists: Option<(String,)> = sqlx::query_as(
        "SELECT d.status FROM rtdb.webhook_deliveries d \
         JOIN rtdb.webhooks w ON w.id = d.webhook_id \
         WHERE d.webhook_id = $1 AND d.id = $2 AND w.db = $3",
    )
    .bind(webhook_id)
    .bind(delivery_id)
    .bind(db)
    .fetch_optional(pool)
    .await?;
    match exists {
        Some(_) => Ok(RedeliverOutcome::StillActive),
        None => Ok(RedeliverOutcome::Missing),
    }
}

/// Bulk form of [`redeliver_delivery`]: resets every `failed` delivery of
/// webhook `id` (scoped to `db`) back to `pending` with attempts 0 and a fresh
/// `next_attempt`, returning the reset rows in delivery-id order. `pending`,
/// `retrying`, and `delivered` rows are untouched. Called by
/// `POST /admin/db/{db}/webhooks/{id}/deliveries/redeliver-failed`.
pub async fn redeliver_failed_deliveries(
    pool: &PgPool,
    webhook_id: i64,
    db: &str,
) -> Result<Vec<DeliveryRow>, RtDbError> {
    type Row = (i64, i32, String, i64, Option<String>, serde_json::Value);
    let mut rows: Vec<Row> = sqlx::query_as(
        "UPDATE rtdb.webhook_deliveries d \
         SET attempts = 0, status = 'pending', next_attempt = $1, last_error = NULL \
         FROM rtdb.webhooks w \
         WHERE d.webhook_id = w.id AND d.webhook_id = $2 AND w.db = $3 \
           AND d.status = 'failed' \
         RETURNING d.id, d.attempts, d.status, d.next_attempt, d.last_error, d.payload",
    )
    .bind(now_ms())
    .bind(webhook_id)
    .bind(db)
    .fetch_all(pool)
    .await?;
    // Postgres does not allow ORDER BY in an UPDATE ... RETURNING; sort here.
    rows.sort_by_key(|(id, _, _, _, _, _)| *id);
    Ok(rows
        .into_iter()
        .map(
            |(id, attempts, status, next_attempt, last_error, payload)| DeliveryRow {
                id,
                attempts,
                status,
                next_attempt,
                last_error,
                payload,
            },
        )
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_delivery_lease_session_bounds_a_vanished_peer() {
        let url = std::env::var("RTDB_TEST_DATABASE_URL")
            .unwrap_or_else(|_| "postgres://rtdb:rtdb@127.0.0.1:55434/rtdb".into());
        let options: PgConnectOptions = url.parse().unwrap();
        let mut lease = DeliveryLease::new(uuid::Uuid::now_v7().as_u128() as i64);
        assert!(lease.acquire_or_verify(&options).await);
        let conn = lease.conn.as_mut().unwrap();
        assert_eq!(
            crate::db::dead_peer_settings(conn).await,
            crate::db::BOUNDED_DEAD_PEER_SETTINGS
        );
    }

    /// SEC-005 denylist additions: CGNAT, benchmarking, NAT64, and 6to4.
    #[test]
    fn denylist_blocks_cgnat_benchmarking_nat64_sixtofour() {
        let blocked = [
            // 100.64.0.0/10 — CGNAT shared address space (both bounds).
            "100.64.0.1",
            "100.127.255.254",
            // 198.18.0.0/15 — benchmarking (both bounds).
            "198.18.0.1",
            "198.19.255.254",
            // NAT64 local-use prefix, blocked outright.
            "64:ff9b:1::1",
            // NAT64 /96 embedding the cloud-metadata IP.
            "64:ff9b::a9fe:a9fe",
            // 6to4 embedding the cloud-metadata IP.
            "2002:a9fe:a9fe::1",
        ];
        for s in blocked {
            let ip: IpAddr = s.parse().expect("parse ip");
            assert!(is_blocked_ip(ip), "{s} must be blocked");
        }
        // 100.63.x (below the /10) and 100.128.x (above) stay allowed.
        assert!(!is_blocked_ip("100.63.255.255".parse().expect("ip")));
        assert!(!is_blocked_ip("100.128.0.1".parse().expect("ip")));
        // 198.17.x (below the /15) and 198.20.x (above) stay allowed.
        assert!(!is_blocked_ip("198.17.0.1".parse().expect("ip")));
        assert!(!is_blocked_ip("198.20.0.1".parse().expect("ip")));
        // A NAT64 /96 wrapping a PUBLIC address stays allowed.
        assert!(!is_blocked_ip("64:ff9b::801:100c".parse().expect("ip"))); // 8.1.16.12
        // A 6to4 wrapping a public address stays allowed.
        assert!(!is_blocked_ip("2002:801:100c::1".parse().expect("ip")));
    }

    #[test]
    fn backoff_is_monotonic_until_capped() {
        // 2^attempts seconds — strictly increasing through the powers of two
        // up to the cap.
        let mut prev = backoff_ms(0);
        for attempts in 1..=8 {
            let next = backoff_ms(attempts);
            assert!(
                next > prev,
                "backoff must increase: {next} not > {prev} at attempts={attempts}"
            );
            prev = next;
        }
        // backoff(8) = 2^8 s = 256_000 ms, still under the 5-min cap.
        assert_eq!(backoff_ms(8), 256_000);
    }

    #[test]
    fn backoff_is_capped_at_five_minutes() {
        assert_eq!(backoff_ms(9), BACKOFF_CAP_MS); // 2^9 s = 512 s > 300 s
        assert_eq!(backoff_ms(20), BACKOFF_CAP_MS);
        assert_eq!(backoff_ms(i32::MAX), BACKOFF_CAP_MS); // overflow-safe
    }

    #[test]
    fn backoff_has_expected_values_within_retry_window() {
        // The first attempts wait exactly 2^attempts seconds.
        assert_eq!(backoff_ms(1), 2_000);
        assert_eq!(backoff_ms(2), 4_000);
        assert_eq!(backoff_ms(3), 8_000);
        assert_eq!(backoff_ms(4), 16_000);
        assert_eq!(backoff_ms(5), 32_000);
        assert_eq!(backoff_ms(6), 64_000);
    }

    #[test]
    fn payload_serializes_camel_case_with_source() {
        let payload = WebhookPayload {
            db: "kanban".into(),
            table: "projects".into(),
            doc_id: "abc123".into(),
            kind: "insert".into(),
            ts: 1_700_000_000_000,
            owner: Some("user@example.com".into()),
            source: "mutate",
        };
        let v = serde_json::to_value(&payload).expect("serialize payload");
        let obj = v.as_object().expect("payload is object");
        // camelCase keys (no snake_case leakage), plus the source tag.
        assert!(obj.contains_key("db"));
        assert!(obj.contains_key("table"));
        assert!(obj.contains_key("docId"));
        assert!(obj.contains_key("kind"));
        assert!(obj.contains_key("ts"));
        assert!(obj.contains_key("owner"));
        assert!(obj.contains_key("source"));
        assert!(!obj.contains_key("doc_id"));
        assert_eq!(obj["db"], "kanban");
        assert_eq!(obj["table"], "projects");
        assert_eq!(obj["docId"], "abc123");
        assert_eq!(obj["kind"], "insert");
        assert_eq!(obj["ts"], 1_700_000_000_000_i64);
        assert_eq!(obj["owner"], "user@example.com");
        assert_eq!(obj["source"], "mutate");
    }

    #[test]
    fn truncate_error_respects_char_boundaries_and_marks_truncation() {
        // Short string is returned verbatim with no marker.
        assert_eq!(truncate_error("short"), "short");
        // A long ASCII string is cut to the ceiling plus the marker.
        let long = "x".repeat(MAX_ERROR_LEN + 50);
        let truncated = truncate_error(&long);
        assert!(truncated.ends_with("..."));
        assert_eq!(truncated.len(), MAX_ERROR_LEN + 3);
        // Multibyte input never splits a code point: the truncate point walks
        // back to a char boundary, so the result is valid UTF-8 by construction.
        let emoji = "😀".repeat(MAX_ERROR_LEN); // 4 bytes per emoji
        let truncated = truncate_error(&emoji);
        assert!(truncated.ends_with("..."));
        assert!(truncated.len() <= MAX_ERROR_LEN + 3);
    }

    // ===================== SEC-001 URL validator =====================
    // Pure IP-range denylist checks first (no network). DNS resolution is
    // exercised in production code; the unit tests use IP literals and the
    // dev escape hatch to avoid flakiness from real lookups.

    #[test]
    fn is_blocked_ip_catches_loopback_private_linklocal_metadata() {
        use std::net::{Ipv4Addr, Ipv6Addr};
        // Loopback.
        assert!(is_blocked_ip(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1))));
        // RFC1918 private ranges.
        assert!(is_blocked_ip(IpAddr::V4(Ipv4Addr::new(10, 1, 2, 3))));
        assert!(is_blocked_ip(IpAddr::V4(Ipv4Addr::new(172, 16, 0, 1))));
        assert!(is_blocked_ip(IpAddr::V4(Ipv4Addr::new(172, 31, 255, 255))));
        assert!(is_blocked_ip(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1))));
        // Link-local — and the cloud-metadata IP specifically.
        assert!(is_blocked_ip(IpAddr::V4(Ipv4Addr::new(169, 254, 169, 254))));
        assert!(is_blocked_ip(IpAddr::V4(Ipv4Addr::new(169, 254, 0, 1))));
        // Multicast + broadcast + unspecified-source.
        assert!(is_blocked_ip(IpAddr::V4(Ipv4Addr::new(224, 0, 0, 1))));
        assert!(is_blocked_ip(IpAddr::V4(Ipv4Addr::new(255, 255, 255, 255))));
        assert!(is_blocked_ip(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0))));
        // IPv6 loopback / unspecified / link-local / ULA / multicast.
        assert!(is_blocked_ip(IpAddr::V6(Ipv6Addr::LOCALHOST)));
        assert!(is_blocked_ip(IpAddr::V6(Ipv6Addr::UNSPECIFIED)));
        assert!(is_blocked_ip("fe80::1".parse().unwrap()));
        assert!(is_blocked_ip("fc00::1".parse().unwrap()));
        assert!(is_blocked_ip("fd00::1".parse().unwrap()));
        assert!(is_blocked_ip("ff02::1".parse().unwrap()));
    }

    #[test]
    fn is_blocked_ip_catches_ipv4_mapped_and_compat_forms() {
        // `[::ffff:a.b.c.d]` parses as an Ipv6 host, so the V4 table has to be
        // consulted through the mapping or the whole denylist is bypassable.
        assert!(is_blocked_ip("::ffff:127.0.0.1".parse().unwrap()));
        assert!(is_blocked_ip("::ffff:169.254.169.254".parse().unwrap()));
        assert!(is_blocked_ip("::ffff:10.0.0.1".parse().unwrap()));
        assert!(is_blocked_ip("::ffff:192.168.1.1".parse().unwrap()));
        assert!(is_blocked_ip("::ffff:172.16.0.1".parse().unwrap()));
        // A public address stays reachable through the mapped spelling.
        assert!(!is_blocked_ip("::ffff:8.8.8.8".parse().unwrap()));
        // Deprecated `::a.b.c.d` compat form resolves through the V4 table too.
        assert!(is_blocked_ip("::10.0.0.1".parse().unwrap()));
        assert!(is_blocked_ip("::169.254.169.254".parse().unwrap()));
        // The compat conversion must not un-block ::1 / :: (they map to
        // 0.0.0.1 / 0.0.0.0, and 0.0.0.1 is not in the V4 table).
        assert!(is_blocked_ip("::1".parse().unwrap()));
        assert!(is_blocked_ip("::".parse().unwrap()));
    }

    #[test]
    fn is_blocked_ip_allows_public_addresses() {
        use std::net::Ipv4Addr;
        // A documented public DNS resolver (8.8.8.8) and a generic 203.0.113/24
        // (TEST-NET-3) address are both non-private.
        assert!(!is_blocked_ip(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8))));
        assert!(!is_blocked_ip(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 10))));
        assert!(!is_blocked_ip("2606:4700:4700::1111".parse().unwrap()));
    }

    #[tokio::test]
    async fn validate_rejects_http_scheme_by_default() {
        let err = validate_webhook_url("http://example.com/hook", false)
            .await
            .expect_err("http rejected when allow_http=false");
        assert!(
            err.contains("https") && err.contains("RTDB_WEBHOOK_ALLOW_HTTP"),
            "error should name the scheme rule and the dev flag: {err}"
        );
    }

    #[tokio::test]
    async fn validate_rejects_bare_schemeless_url() {
        let err = validate_webhook_url("example.com/hook", false)
            .await
            .expect_err("schemeless url is invalid");
        // url::Url treats `example.com/...` as a relative path with no scheme.
        assert!(
            err.contains("invalid URL") || err.contains("scheme"),
            "got: {err}"
        );
    }

    #[tokio::test]
    async fn validate_rejects_embedded_credentials() {
        let err = validate_webhook_url("https://user:pass@example.com/hook", false)
            .await
            .expect_err("embedded credentials are rejected");
        assert!(err.contains("credentials"), "got: {err}");
    }

    #[tokio::test]
    async fn validate_rejects_ip_literal_in_blocked_range() {
        // Loopback, private, link-local, and the metadata IP all rejected
        // regardless of port/path. No DNS round-trip needed.
        let cases = [
            "https://127.0.0.1/hook",
            "https://10.0.0.1:8443/hook",
            "https://192.168.1.1/hook",
            "https://169.254.169.254/latest/meta-data/",
            "https://[::1]/hook",
            "https://[fe80::1]/hook",
            "https://[::ffff:169.254.169.254]/latest/meta-data/",
            "https://[::ffff:127.0.0.1]/hook",
            "https://[::ffff:10.0.0.1]/hook",
        ];
        for url in cases {
            let err = validate_webhook_url(url, false).await.unwrap_err();
            assert!(
                err.contains("blocked") || err.contains("metadata"),
                "url {url}: expected blocked-range error, got {err}"
            );
        }
    }

    #[tokio::test]
    async fn validate_rejects_known_metadata_hostnames() {
        // The textual cloud-metadata hostnames are rejected before any DNS
        // lookup, so the test is fast and network-independent.
        for host in ["metadata.google.internal", "169.254.169.254"] {
            let url = format!("https://{host}/");
            let err = validate_webhook_url(&url, false).await.unwrap_err();
            assert!(err.contains("metadata"), "{url}: got {err}");
        }
    }

    #[tokio::test]
    async fn validate_allow_http_opens_dev_hatch_for_loopback() {
        // With the dev flag on, http + 127.0.0.1 is permitted — this is the
        // path the integration test's local axum receiver exercises.
        validate_webhook_url("http://127.0.0.1:9999/hook", true)
            .await
            .expect("dev hatch permits local http");
        // The https requirement is also relaxed.
        validate_webhook_url("http://example.com/hook", true)
            .await
            .expect("dev hatch permits http scheme");
    }

    #[tokio::test]
    async fn validate_allow_http_still_requires_a_real_scheme_and_host() {
        // The dev flag is not a free pass for junk: an empty host or unknown
        // scheme must still fail.
        assert!(
            validate_webhook_url("ftp://example.com/hook", true)
                .await
                .is_err()
        );
        assert!(validate_webhook_url("http://", true).await.is_err());
    }

    #[tokio::test]
    async fn validate_accepts_https_ip_literal_in_public_range() {
        // A public IP literal with https must pass the literal check (no DNS).
        validate_webhook_url("https://203.0.113.10/hook", false)
            .await
            .expect("public IP literal with https is allowed");
    }

    #[test]
    fn delivery_time_check_applies_the_ssrf_policy_without_dns() {
        // allow_http off: http and IP-literal private targets are refused.
        assert!(check_webhook_url("http://example.com/hook", false).is_err());
        assert!(check_webhook_url("https://172.18.0.1:9092/hook", false).is_err());
        assert!(check_webhook_url("https://[::1]/hook", false).is_err());
        // A public https hostname still needs resolving; a public literal does not.
        assert_eq!(
            check_webhook_url("https://example.com/hook", false),
            Ok(Some(("example.com".to_string(), 443)))
        );
        assert_eq!(
            check_webhook_url("https://203.0.113.10/hook", false),
            Ok(None)
        );
        // allow_http on: the dev hatch accepts the same private http target.
        assert_eq!(
            check_webhook_url("http://172.18.0.1:9092/hook", true),
            Ok(None)
        );
    }

    #[test]
    fn normalize_webhook_url_rejects_control_characters_and_normalizes() {
        assert!(normalize_webhook_url("http://h/f\r\nX: y").is_err());
        assert!(normalize_webhook_url("http://h/\0").is_err());
        assert!(normalize_webhook_url("http://h/a\tb").is_err());
        assert_eq!(
            normalize_webhook_url("  HTTP://Example.COM  ").as_deref(),
            Ok("http://example.com/")
        );
    }

    // ===================== SEC-115 delivery signing =====================

    #[test]
    fn generate_secret_is_64_hex_chars_and_unique() {
        let a = generate_secret();
        let b = generate_secret();
        // 256 bits → 32 bytes → 64 hex chars.
        assert_eq!(a.len(), 64, "secret is 64 hex chars: {a}");
        assert!(
            a.chars().all(|c| c.is_ascii_hexdigit()),
            "secret is hex: {a}"
        );
        // Two consecutive draws differ (CSPRNG; collision over 256 bits is
        // cryptographically infeasible — a repeat here means SysRng is broken).
        assert_ne!(a, b, "two generated secrets must differ");
    }

    // ===================== RT-135 event normalization =====================

    #[test]
    fn normalize_events_collapses_wildcard_and_dedupes() {
        // Any list containing '*' collapses to the single-element wildcard:
        // a mixed `['*', 'delete']` list means "all events", not
        // "everything except what the second element accidentally excludes".
        let mixed = vec!["*".to_string(), "delete".to_string()];
        assert_eq!(normalize_events(&mixed), vec!["*".to_string()]);
        let mixed_dupe = vec!["*".to_string(), "delete".to_string(), "delete".to_string()];
        assert_eq!(normalize_events(&mixed_dupe), vec!["*".to_string()]);
        // Order-preserving dedupe of concrete kinds.
        let dupes = vec![
            "insert".to_string(),
            "insert".to_string(),
            "delete".to_string(),
        ];
        assert_eq!(
            normalize_events(&dupes),
            vec!["insert".to_string(), "delete".to_string()]
        );
        // A plain wildcard and a plain list pass through unchanged.
        assert_eq!(normalize_events(&["*".to_string()]), vec!["*".to_string()]);
        assert_eq!(
            normalize_events(&["insert".to_string(), "delete".to_string()]),
            vec!["insert".to_string(), "delete".to_string()]
        );
        assert!(normalize_events(&[]).is_empty());
    }

    // ===================== IMP-038 / IMP-039 knob parsing =====================

    #[test]
    fn retention_and_overlap_knobs_parse_env() {
        // These readers consult the process env; under nextest each test gets
        // its own process, so a value set here cannot leak into other tests.
        // The defaults must hold when the vars are unset.
        let retention = delivery_retention_ms();
        let overlap = secret_overlap_ms();
        assert_eq!(retention, DEFAULT_DELIVERY_RETENTION_MS);
        assert_eq!(overlap, DEFAULT_SECRET_OVERLAP_MS);
        // The documented defaults: 7 days, 24 hours.
        assert_eq!(retention, 7 * 24 * 3600 * 1000);
        assert_eq!(overlap, 24 * 3600 * 1000);
    }

    #[test]
    fn signature_roundtrips_and_rejects_tamper() {
        let secret = "whsec-abc";
        let body = br#"{"db":"x","table":"t","docId":"d1","kind":"insert","ts":1}"#;
        let ts = 1_700_000_000_000_i64;
        let sig = compute_signature(secret, ts, body);
        // Verifies against the same inputs.
        assert!(
            verify_signature(secret, ts, body, &sig),
            "signature verifies against the same inputs"
        );
        // Hex tag is 64 chars (SHA-256 → 32 bytes → 64 hex).
        assert_eq!(sig.len(), 64);
        // Tampered body fails.
        assert!(!verify_signature(secret, ts, b"different", &sig));
        // Tampered timestamp fails.
        assert!(!verify_signature(secret, ts + 1, body, &sig));
        // Different secret fails.
        assert!(!verify_signature("whsec-other", ts, body, &sig));
        // Non-hex signature fails (constant-time path short-circuits on
        // malformed input — reveals only "malformed", not a near-miss).
        assert!(!verify_signature(secret, ts, body, "not-hex!!"));
    }
}
