//! The dormant-database sweep (RT-670). A database's scheduler and reaper only
//! exist beside its committer, and the committer only spawns on demand, so
//! after a restart or an owner's death its due work would wait for a client.
//! The sweep finds such databases with read-only probes and spawns them through
//! the ordinary `channel_for`/ownership-lease path. It writes nothing itself.

use super::lease::{db_ownership_key, lease_is_held};
use super::*;
use sqlx::AssertSqlSafe;
use std::collections::{HashMap, HashSet};

/// Spawns between two pauses. `ensure_table`/`reset_running` run in the spawned
/// scheduler after `channel_for` returns, so pacing is what bounds them.
const WAKE_BATCH: usize = 8;
const WAKE_BATCH_PAUSE: std::time::Duration = std::time::Duration::from_millis(250);
/// Bound on one database's discovery reads, so one locked table cannot stall
/// the pass.
const PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);
/// Consecutive spawn failures that end a pass. A lease acquire can wait out its
/// timeout under the registry lock, so a server out of Postgres connections
/// must not repeat that wait for every remaining database.
const MAX_CONSECUTIVE_SPAWN_FAILURES: usize = 3;

/// Which side tables a database has, read from the catalog so that the probe
/// never creates one.
#[derive(Default, Clone, Copy)]
struct SideTables {
    scheduled: bool,
    /// Tables created before external jobs have no `external` column until the
    /// scheduler's next `ensure_table`.
    scheduled_external: bool,
    workflows: bool,
}

/// True when a `ttl` table holds a row the reaper would delete now. A `ttl`
/// declaration alone is not work: idle reclaim would retire the database and
/// every pass would spawn it again. Runs on the caller's connection, so a probe
/// never needs a second one; a missing `meta` table reads as "no schema".
pub(super) async fn has_expired_rows(
    conn: &mut sqlx::PgConnection,
    schema: &str,
) -> Result<bool, RtDbError> {
    let stored: Option<sqlx::types::Json<crate::schema::SchemaDef>> =
        match sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT value FROM \"{schema}\".meta WHERE key = 'schema'"
        )))
        .fetch_optional(&mut *conn)
        .await
        {
            Ok(row) => row,
            // The backing schema was dropped outside `delete-db`.
            Err(sqlx::Error::Database(err))
                if matches!(err.code().as_deref(), Some("3F000" | "42P01")) =>
            {
                return Ok(false);
            }
            Err(err) => return Err(err.into()),
        };
    let Some(sqlx::types::Json(def)) = stored else {
        return Ok(false);
    };
    let now = crate::db::now_ms();
    for (table, table_def) in &def.tables {
        let Some(ttl) = &table_def.ttl else {
            continue;
        };
        let table = crate::ddl::pg_table(table);
        let column = crate::ddl::pg_col(&ttl.field);
        let expired: bool = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT EXISTS(SELECT 1 FROM \"{schema}\".\"{table}\"
             WHERE \"{column}\" IS NOT NULL AND \"{column}\" < $1)"
        )))
        .bind(now)
        .fetch_one(&mut *conn)
        .await?;
        if expired {
            return Ok(true);
        }
    }
    Ok(false)
}

/// [`has_expired_rows`] for `db`, on a connection of its own. Idle reclaim asks
/// this between its other probes, which each release their connection, so it
/// needs its own.
pub(super) async fn db_has_expired_rows(pool: &PgPool, db: &str) -> Result<bool, RtDbError> {
    crate::db::validate_db_name(db)?;
    let mut tx = probe_transaction(pool).await?;
    let expired = has_expired_rows(&mut tx, &crate::ddl::pg_schema(db)).await;
    tx.rollback().await?;
    expired
}

/// A transaction for one probe's reads. It carries its own statement timeout,
/// below `PROBE_TIMEOUT`: a probe the caller drops would otherwise wait on a
/// table lock inside Postgres and keep its pool connection.
async fn probe_transaction(
    pool: &PgPool,
) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, RtDbError> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET LOCAL statement_timeout = '4s'")
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

impl Committers {
    /// One sweep over `names`: spawns every database that has background work
    /// and nobody running it. Returns how many it spawned. A database that
    /// cannot be probed or spawned is logged and skipped.
    ///
    /// Skipped without touching the entry's idle clock: quiesced databases,
    /// databases already running here (multi-instance: owned here), and
    /// databases whose lease another replica holds.
    pub async fn wake_dormant(&self, names: &[String]) -> usize {
        let (names, tables) = match self.wake_candidates(names).await {
            Ok(found) => found,
            Err(err) => {
                tracing::warn!(error = %err, "wake sweep: discovery failed");
                return 0;
            }
        };
        let mut woken = 0;
        let mut failures = 0;
        for db in &names {
            let running = if self.multi_instance {
                self.is_owner(db).await
            } else {
                self.is_spawned(db).await
            };
            if running {
                continue;
            }
            let side = tables.get(db).copied().unwrap_or_default();
            let probe = tokio::time::timeout(PROBE_TIMEOUT, self.needs_waking(db, side)).await;
            match probe {
                Ok(Ok(true)) => {}
                Ok(Ok(false)) => continue,
                Ok(Err(err)) => {
                    tracing::warn!(db = %db, error = %err, "wake sweep: probe failed");
                    continue;
                }
                Err(_) => {
                    tracing::warn!(db = %db, "wake sweep: probe timed out");
                    continue;
                }
            }
            // Not wrapped in a timeout: cancelling `channel_for` mid-drain
            // would leave the entry draining. It bounds its own drain wait.
            // `upgrade` retires a cached shadow, which runs no pollers.
            match self.channel_for(db, self.multi_instance).await {
                Ok((_, shadow)) if !(shadow && self.multi_instance) => {
                    failures = 0;
                    tracing::info!(db = %db, "wake sweep: started tasks for pending background work");
                    woken += 1;
                    if woken % WAKE_BATCH == 0 {
                        tokio::time::sleep(WAKE_BATCH_PAUSE).await;
                    }
                }
                // Another replica won the lease between the probe and here.
                Ok(_) => {}
                Err(err) => {
                    tracing::warn!(db = %db, error = %err, "wake sweep: spawn failed");
                    failures += 1;
                    if failures == MAX_CONSECUTIVE_SPAWN_FAILURES {
                        tracing::warn!("wake sweep: spawns keep failing, ending this pass");
                        break;
                    }
                }
            }
        }
        woken
    }

    /// True when a committer for `db` is running here, or another replica
    /// holds its lease: writes may be queued in it that no read shows yet.
    pub(crate) async fn may_hold_writes(&self, db: &str) -> Result<bool, RtDbError> {
        if self.is_spawned(db).await {
            return Ok(true);
        }
        Ok(self.multi_instance && lease_is_held(&self.pool, db_ownership_key(db)).await?)
    }

    /// The unquiesced, registered members of `names` in the order given, with
    /// the side tables each one has.
    async fn wake_candidates(
        &self,
        names: &[String],
    ) -> Result<(Vec<String>, HashMap<String, SideTables>), RtDbError> {
        let open: HashSet<String> = sqlx::query_scalar(
            "SELECT name FROM rtdb_auth.databases WHERE name = ANY($1) AND NOT quiesced",
        )
        .bind(names)
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .collect();
        let names: Vec<String> = names
            .iter()
            .filter(|n| open.contains(*n))
            .cloned()
            .collect();
        let schemas: HashMap<String, &String> = names
            .iter()
            .map(|db| (crate::ddl::pg_schema(db), db))
            .collect();
        let rows: Vec<(String, String, bool)> = sqlx::query_as(
            "SELECT n.nspname::text, c.relname::text, EXISTS(
                 SELECT 1 FROM pg_attribute a
                 WHERE a.attrelid = c.oid AND a.attname = 'external' AND NOT a.attisdropped)
             FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = ANY($1) AND c.relkind = 'r'
               AND c.relname IN ('scheduled_txns', 'workflows')",
        )
        .bind(schemas.keys().cloned().collect::<Vec<_>>())
        .fetch_all(&self.pool)
        .await?;
        let mut tables: HashMap<String, SideTables> = HashMap::new();
        for (schema, relation, has_external) in rows {
            let Some(db) = schemas.get(&schema) else {
                continue;
            };
            let side = tables.entry((*db).clone()).or_default();
            if relation == "workflows" {
                side.workflows = true;
            } else {
                side.scheduled = true;
                side.scheduled_external = has_external;
            }
        }
        Ok((names, tables))
    }

    /// True when `db` has pending or orphaned-`running` work, or expired TTL
    /// rows, and no replica holds its lease. Both are what keep idle reclaim
    /// from retiring a database (`supervisor::reclaim_idle_pass` runs the same
    /// checks), so the two never fight.
    async fn needs_waking(&self, db: &str, side: SideTables) -> Result<bool, RtDbError> {
        crate::db::validate_db_name(db)?;
        let schema = crate::ddl::pg_schema(db);
        let mut tx = probe_transaction(&self.pool).await?;
        let mut work = false;
        if side.scheduled {
            let internal = if side.scheduled_external {
                " AND NOT external"
            } else {
                ""
            };
            work = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT EXISTS(SELECT 1 FROM \"{schema}\".scheduled_txns
                 WHERE status IN ('pending', 'running'){internal})"
            )))
            .fetch_one(&mut *tx)
            .await?;
        }
        if !work && side.workflows {
            work = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT EXISTS(SELECT 1 FROM \"{schema}\".workflows
                 WHERE status IN ('pending', 'waiting', 'running'))"
            )))
            .fetch_one(&mut *tx)
            .await?;
        }
        if !work {
            work = has_expired_rows(&mut tx, &schema).await?;
        }
        tx.rollback().await?;
        if work && self.multi_instance {
            return Ok(!lease_is_held(&self.pool, db_ownership_key(db)).await?);
        }
        Ok(work)
    }

    /// The server's sweep loop: one pass at once, then every `interval`.
    /// `None` when `interval` is zero. Started by the server binary only, never
    /// by `AppState::new`: test processes share a Postgres and would run each
    /// other's jobs.
    #[must_use]
    pub fn spawn_wake_sweep(
        &self,
        interval: std::time::Duration,
    ) -> Option<tokio::task::JoinHandle<()>> {
        if interval.is_zero() {
            return None;
        }
        let committers = self.clone();
        Some(tokio::spawn(async move {
            loop {
                match crate::db::list_databases(&committers.pool).await {
                    Ok(names) => {
                        committers.wake_dormant(&names).await;
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "wake sweep: listing databases failed")
                    }
                }
                tokio::time::sleep(interval).await;
            }
        }))
    }
}
