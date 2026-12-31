//! Reactive WebSocket client for par-rt-db (`ws` feature).
//!
//! One long-lived connection to `/sync` runs in a background driver task. Callers
//! get an ergonomic, cloneable handle ([`RtDbClient`]) that exposes synchronous
//! [`subscribe`](RtDbClient::subscribe) (returning a [`Subscription`] backed by a
//! `tokio::sync::watch` channel) and async [`mutate`](RtDbClient::mutate) with
//! idempotency. The driver owns the socket; on disconnect it reconnects with
//! jittered exponential backoff, re-authenticates, and re-establishes every
//! active subscription.
//!
//! # Calls made without a session
//!
//! This table is the queueing rule for `mutate`, the schedule methods
//! (`schedule`, `cancel_schedule`, `pause_schedule`, `resume_schedule`,
//! `list_schedules`) and the workflow methods (`start_workflow`,
//! `cancel_workflow`, `signal_workflow`, `list_workflows`).
//!
//! | When the call is made | What happens |
//! | --- | --- |
//! | Connected | Sent immediately; waits behind a replay still going out or a full rate window |
//! | Connecting, including the first dial | Queued |
//! | Reconnect backoff | Queued; the call also cuts the wait short and redials |
//! | Idle because `get_token` returned `None` | Queued; the call also asks for the token again |
//! | Idle because the server rejected the credential (`4401`) | Rejected (`client is closed`); the call also starts a new attempt, as [`RtDbClient::connect`] does |
//! | After [`RtDbClient::close`] | Rejected (`client is closed`) |
//!
//! Besides these calls and `connect()`, only a new subscription, presence join
//! or change feed cuts a wait short. Presence updates, leaves and feed
//! acknowledgments never do.
//!
//! A call whose frame would exceed the server's 64 KiB cap is rejected at once
//! (`BAD_REQUEST`), in every state.
//!
//! Each handshake replays the subscriptions, presence rooms, change feeds and
//! queued calls. The server closes a connection that sends more than 200 frames
//! in 10 s, so every frame of a session counts against one budget: once 150 were
//! sent in the last 11 s, replay and live frames wait and go out in call order
//! as the window frees. Heartbeat pings never wait. A waiting presence update is
//! dropped when a newer one for the same room is queued. A call still waiting
//! was never sent: a dropped connection keeps it for the next session, and
//! [`RtDbClient::close`] rejects it.
//!
//! Queued calls are sent after the next successful handshake, in call order.
//! They are rejected instead if the server rejects the credential
//! (`authentication failed`, code `UNAUTHORIZED` or `FORBIDDEN`) or the client is closed first. A call that was
//! sent but not yet acknowledged when the connection drops is rejected and
//! never resent. The queue has no size limit or expiry, and dropping the
//! future does not withdraw a queued call, so a caller that times out should
//! assume it may still be applied.
//!
//! Wire vocabulary is shared with the server and the TS client via
//! [`crate::wire`]: tags and casing are load-bearing and are not redefined here.
//!
//! Design: `docs/superpowers/specs/2026-07-22-rust-client-design.md` (Reactive WS
//! client). The lifecycle follows `ts-client/src/client.ts`, but queueing
//! differs: the TypeScript client also queues calls made after a `4401`, keeps
//! already-queued calls through one, replays them grouped by kind, and does not
//! redial early when a call is made during backoff.

#![cfg(feature = "ws")]

mod client;
mod driver;
mod server_msg;
mod state;
#[cfg(test)]
mod tests;

pub use client::{Presence, RtDbClient, Subscription};
pub use state::{ClientStatus, Config, ConnectionState, PresenceSnapshot, Snapshot};

// Re-export only for `crate::ws::sync_url` consumers (admin's `/admin/stream`);
// unused when that feature is off.
#[allow(unused_imports)]
pub(crate) use driver::sync_url;
