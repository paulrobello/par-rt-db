//! Data plane and query introspection: `query`, `watch`, `mutate` (machine
//! token) plus the admin-side `explain` and `slow-queries`.

use anyhow::{Context, Result};
use par_rt_db_client::{
    ConnectionState, ErrorCode, Query, RtDbClient, RtDbError, Snapshot, Transaction,
};
use serde::Deserialize;

use crate::args::Cli;
use crate::output::map_err;

use super::{admin_client, data_client, read_json_arg, require_admin, require_db, require_token};

pub(crate) async fn run_query(cli: &Cli, query: &str) -> Result<()> {
    let db = require_db(cli)?;
    let token = require_token(cli)?;
    let json = read_json_arg(query)?;
    let q: Query = serde_json::from_str(&json).context("parsing Query JSON")?;
    let c = data_client(cli, &db, &token);
    let result: serde_json::Value = c.run(q).await.map_err(map_err)?;
    println!("{}", serde_json::to_string_pretty(&result)?);
    Ok(())
}

/// Map a connection state to the terminal failure it represents, if any.
///
/// `Idle` after a `connect()` is the auth rejection: the ws driver parks there
/// on `SessionOutcome::AuthFailed` and never retries, and it does not error the
/// subscription — so without this the tail would print nothing and hang
/// forever on a bad token. `Connecting` / `Reconnecting` are transient by
/// design and must keep the tail alive across a blip.
fn watch_terminal_error(state: ConnectionState) -> Option<RtDbError> {
    match state {
        ConnectionState::Idle => Some(RtDbError::new(
            ErrorCode::Unauthorized,
            "authentication failed — check --token (or RTDB_TOKEN) and --db",
        )),
        ConnectionState::Closed => Some(RtDbError::internal("connection closed")),
        ConnectionState::Connecting
        | ConnectionState::Connected
        | ConnectionState::Reconnecting => None,
    }
}

/// Tail a live query: subscribe over the reactive ws client and print the
/// initial result plus every subsequent `queryUpdate` until Ctrl-C.
///
/// Output is NDJSON — one compact JSON line per result — so the stream pipes
/// into `jq`/`while read`; `run_query` pretty-prints its single result instead.
/// The progress note goes to stderr so stdout stays pure NDJSON.
pub(crate) async fn run_watch(cli: &Cli, query: &str) -> Result<()> {
    let db = require_db(cli)?;
    let token = require_token(cli)?;
    let json = read_json_arg(query)?;
    let q: Query = serde_json::from_str(&json).context("parsing Query JSON")?;

    let client = RtDbClient::new(&cli.url, &db, move || {
        let token = token.clone();
        async move { Some(token) }
    });
    // `connect` publishes nothing itself: the driver owns `Connecting` and
    // publishes it when it dials. The loop reads the state only after a
    // change, so the value this receiver starts on (the default `Idle`, or
    // `Connecting` if the driver already got there) is never mistaken for an
    // auth failure.
    client.connect();
    let mut status = client.status_receiver();
    let mut sub = client.subscribe(q);
    eprintln!("watching {db} — Ctrl-C to stop");

    // One signal listener for the whole loop: re-creating the future each
    // iteration would drop and re-register the handler, and a SIGINT landing
    // in that window would be missed.
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);

    loop {
        tokio::select! {
            signal = &mut ctrl_c => {
                signal.context("waiting for Ctrl-C")?;
                client.close();
                return Ok(());
            }
            changed = sub.changed() => {
                changed.map_err(map_err)?;
                match sub.snapshot() {
                    Snapshot::Value(v) => println!("{}", serde_json::to_string(&v)?),
                    Snapshot::Error(e) => return Err(map_err(e)),
                    // The receiver starts at Pending and only ever leaves it.
                    Snapshot::Pending => {}
                }
            }
            changed = status.changed() => {
                if changed.is_err() {
                    return Err(map_err(RtDbError::internal("client driver stopped")));
                }
                if let Some(e) = watch_terminal_error(client.status().state) {
                    return Err(map_err(e));
                }
            }
        }
    }
}

pub(crate) async fn run_mutate(cli: &Cli, txn: &str) -> Result<()> {
    let db = require_db(cli)?;
    let token = require_token(cli)?;
    let json = read_json_arg(txn)?;
    let t: Transaction = serde_json::from_str(&json).context("parsing Transaction JSON")?;
    let c = data_client(cli, &db, &token);
    let results = c.mutate(&t, None).await.map_err(map_err)?;
    println!("{}", serde_json::to_string_pretty(&results)?);
    Ok(())
}

/// `mutate-batch`: N independent transactions in one HTTP round trip. Each
/// entry is `{txn, idempotencyKey?}`; outcomes print as one aligned JSON
/// array of per-slot `{ok, results|error}`. Deliberately NOT atomic — one
/// failing entry never rolls back the others.
/// One `mutate-batch` entry. Unknown names are refused: a misspelled
/// `idempotencyKey` would silently lose the retry protection.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BatchEntry {
    txn: Transaction,
    idempotency_key: Option<String>,
}

pub(crate) async fn run_mutate_batch(cli: &Cli, txns: &str) -> Result<()> {
    let db = require_db(cli)?;
    let token = require_token(cli)?;
    let json = read_json_arg(txns)?;
    let parsed: Vec<serde_json::Value> =
        serde_json::from_str(&json).context("parsing mutate-batch entries JSON array")?;
    // Every entry is parsed before anything is sent.
    let entries = parsed
        .into_iter()
        .enumerate()
        .map(|(i, v)| {
            serde_json::from_value::<BatchEntry>(v).with_context(|| format!("parsing entry {i}"))
        })
        .collect::<Result<Vec<_>>>()?;
    let c = data_client(cli, &db, &token);
    let refs: Vec<(&Transaction, Option<&str>)> = entries
        .iter()
        .map(|e| (&e.txn, e.idempotency_key.as_deref()))
        .collect();
    let outcomes = c.batch_mutate(&refs).await.map_err(map_err)?;
    println!("{}", serde_json::to_string_pretty(&outcomes)?);
    Ok(())
}

pub(crate) async fn run_explain(cli: &Cli, query: &str) -> Result<()> {
    let db = require_db(cli)?;
    require_admin(cli)?;
    let json = read_json_arg(query)?;
    let q: Query = serde_json::from_str(&json).context("parsing Query JSON")?;
    let c = admin_client(cli)?;
    let result = c.explain_query(&db, &q, None).await.map_err(map_err)?;
    println!("{}", serde_json::to_string_pretty(&result)?);
    Ok(())
}

pub(crate) async fn run_slow_queries(
    cli: &Cli,
    db: &Option<String>,
    limit: Option<u32>,
) -> Result<()> {
    require_admin(cli)?;
    let c = admin_client(cli)?;
    let result = c
        .get_slow_queries(db.as_deref(), limit)
        .await
        .map_err(map_err)?;
    println!("{}", serde_json::to_string_pretty(&result)?);
    Ok(())
}
