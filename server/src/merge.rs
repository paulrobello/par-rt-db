//! Anon→real account merge (FM-27): pure derivation of principal-bearing
//! fields from a table def, the doc rewrite, and the cross-database
//! orchestration. See docs/superpowers/specs/2026-08-14-anon-merge-design.md.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};

use crate::error::RtDbError;
use crate::query::FilterExpr;
use crate::schema::{FieldType, TableDef};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FieldKind {
    /// A scalar string field: rewrite is a whole-value swap.
    Scalar,
    /// An array-of-strings field: rewrite is element swap + dedupe.
    Array,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PrincipalField {
    pub field: String,
    pub kind: FieldKind,
}

/// Per-db outcome of `RunMergeUsers`: restamped-doc counts per table and the
/// rows skipped because the restamp would violate a unique index.
/// `Deserialize` (Stage 4c): a forwarded merge's result decodes back on the
/// origin replica.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeDbResult {
    pub tables: BTreeMap<String, usize>,
    pub conflicts: Vec<MergeConflict>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeConflict {
    pub table: String,
    pub id: String,
}

/// Whether values of this declared type are string-comparable (so a scalar
/// swap is sound). `Optional` unwraps; a `Union` qualifies only if every
/// variant does; a string-valued `Literal` qualifies.
fn string_compatible(ty: &FieldType) -> bool {
    match ty {
        FieldType::String | FieldType::Id { .. } => true,
        FieldType::Optional { inner } | FieldType::Array { element: inner } => {
            string_compatible(inner)
        }
        FieldType::Union { variants } => variants.iter().all(string_compatible),
        FieldType::Literal { value } => value.is_string(),
        _ => false,
    }
}

/// The rewrite kind a declared field supports: `Scalar` for string-compatible
/// types, `Array` for array-of-strings, `None` when neither (skip with a
/// warning — over-approximate to skipping, never fail the merge).
fn rewrite_kind(ty: &FieldType) -> Option<FieldKind> {
    match ty {
        FieldType::Array { element } if string_compatible(element) => Some(FieldKind::Array),
        FieldType::Optional { inner } => rewrite_kind(inner),
        ty if string_compatible(ty) => Some(FieldKind::Scalar),
        _ => None,
    }
}

/// `true` for the exact principal marker `{"$user": true}` anywhere in a
/// value — including nested inside an `In` array. Mirrors
/// `txn.rs::user_eq_fields`' marker test, but broader: the merge walker must
/// find EVERY field referencing the anon uid, not only stampable Eq leaves.
fn mentions_user_marker(v: &serde_json::Value) -> bool {
    if let serde_json::Value::Object(map) = v
        && map.len() == 1
    {
        return map.get("$user").and_then(|x| x.as_bool()) == Some(true);
    }
    v.as_array()
        .is_some_and(|arr| arr.iter().any(mentions_user_marker))
}

/// Collects every field that can carry a user principal for this table:
/// `ownerField`, `collaboratorsField`, and every field of the `authorize`
/// predicate whose comparison value mentions the `$user` marker (the walk
/// descends `And`/`Or`/`Not` and checks every value-bearing variant — a new
/// `FilterExpr` variant is a compile-visible change site here). The rewrite
/// kind comes from the field's declared type, so a field arriving from two
/// sources (ownerField AND authorize) dedupes consistently.
pub(crate) fn principal_bearing_fields(table: &TableDef) -> Vec<PrincipalField> {
    let mut out: Vec<PrincipalField> = Vec::new();
    let push = |name: &str, out: &mut Vec<PrincipalField>| match table.fields.get(name) {
        Some(ty) => match rewrite_kind(ty) {
            Some(kind) => {
                if !out.iter().any(|f| f.field == name) {
                    out.push(PrincipalField {
                        field: name.to_string(),
                        kind,
                    });
                }
            }
            None => tracing::warn!(
                field = name,
                "merge: principal-bearing field is not string or array-of-strings; skipping"
            ),
        },
        None => tracing::warn!(
            field = name,
            "merge: principal-bearing field not declared; skipping"
        ),
    };

    if let Some(owner) = &table.owner_field {
        push(owner, &mut out);
    }
    if let Some(collab) = &table.collaborators_field {
        push(collab, &mut out);
    }
    if let Some(authorize) = &table.authorize {
        fn walk_authorize(
            expr: &FilterExpr,
            out: &mut Vec<PrincipalField>,
            push: &impl Fn(&str, &mut Vec<PrincipalField>),
        ) {
            match expr {
                FilterExpr::Eq { field, value }
                | FilterExpr::Neq { field, value }
                | FilterExpr::Gt { field, value }
                | FilterExpr::Gte { field, value }
                | FilterExpr::Lt { field, value }
                | FilterExpr::Lte { field, value }
                | FilterExpr::Contains { field, value } => {
                    if mentions_user_marker(value) {
                        push(field, out);
                    }
                }
                FilterExpr::In { field, values } => {
                    if values.iter().any(mentions_user_marker) {
                        push(field, out);
                    }
                }
                FilterExpr::And { exprs } | FilterExpr::Or { exprs } => {
                    for e in exprs {
                        walk_authorize(e, out, push);
                    }
                }
                FilterExpr::Not { expr } => walk_authorize(expr, out, push),
                FilterExpr::Exists { .. } => {}
                // Relative-time predicates are rejected in authorize
                // predicates at push; no principal-bearing value to inspect.
                FilterExpr::OlderThan { .. } => {}
            }
        }
        walk_authorize(authorize, &mut out, &push);
    }
    out
}

/// Rewrites occurrences of `anon` to `real` in `doc` for exactly the given
/// principal-bearing fields. Scalar: whole-value swap when the value equals
/// `anon`. Array: drop `anon` elements, append `real` unless already present.
/// Returns whether anything changed. Never touches other values.
pub(crate) fn rewrite_doc(
    doc: &mut serde_json::Map<String, serde_json::Value>,
    fields: &[PrincipalField],
    anon: &str,
    real: &str,
) -> bool {
    let mut changed = false;
    for pf in fields {
        let Some(value) = doc.get_mut(&pf.field) else {
            continue;
        };
        match pf.kind {
            FieldKind::Scalar => {
                if value.as_str() == Some(anon) {
                    *value = serde_json::Value::String(real.to_string());
                    changed = true;
                }
            }
            FieldKind::Array => {
                let Some(arr) = value.as_array_mut() else {
                    continue;
                };
                let had_anon = arr.iter().any(|v| v.as_str() == Some(anon));
                if !had_anon {
                    continue;
                }
                arr.retain(|v| v.as_str() != Some(anon));
                if !arr.iter().any(|v| v.as_str() == Some(real)) {
                    arr.push(serde_json::Value::String(real.to_string()));
                }
                changed = true;
            }
        }
    }
    changed
}

/// The `WHERE` clause matching every row of a table that [`rewrite_doc`] could
/// change, soft-deleted rows included. Every placeholder takes the anon uid;
/// the count of them is returned. The committer arm and the orchestrator's
/// pre-check share it, so the check cannot look for less than the arm rewrites.
pub(crate) fn principal_predicate(table: &TableDef, fields: &[PrincipalField]) -> (String, usize) {
    let indexed = crate::ddl::indexed_fields(table);
    let predicates: Vec<String> = fields
        .iter()
        .zip(1..)
        .map(|(pf, n)| match pf.kind {
            FieldKind::Scalar if indexed.contains(&pf.field) => {
                format!("\"{}\" = ${n}", crate::ddl::pg_col(&pf.field))
            }
            FieldKind::Scalar => format!("\"doc\"->'{}' = to_jsonb(${n}::text)", pf.field),
            FieldKind::Array => format!("\"doc\"->'{}' @> to_jsonb(${n}::text)", pf.field),
        })
        .collect();
    (predicates.join(" OR "), fields.len())
}

/// What one database needs from [`merge_users`].
enum Restamp {
    /// Submit to the committer.
    Committer,
    /// The committer would rewrite nothing.
    Nothing,
    /// No schema, so no documents to restamp.
    NoSchema,
}

/// Decides whether a database must go through its committer, by reads only.
/// Any read error is returned: it never counts as nothing to merge.
///
/// A skip needs both: no committer that could hold queued writes, and a change
/// log head that did not move while the reads ran. A committer can take a write
/// and retire between two looks, and the head shows what it committed.
async fn restamp_needed(
    state: &crate::AppState,
    db: &str,
    anon_id: &str,
) -> Result<Restamp, RtDbError> {
    let committers = &state.realtime.committers;
    if committers.may_hold_writes(db).await? {
        return Ok(Restamp::Committer);
    }
    let before = change_head(&state.pool, db).await?;
    let schema = crate::db::load_schema(&state.pool, db).await?;
    if has_footprint(&state.pool, db, schema.as_ref(), anon_id).await?
        || committers.may_hold_writes(db).await?
    {
        return Ok(Restamp::Committer);
    }
    // Read after the committer look: a committer that is gone by then has
    // finished its writes.
    if before.is_none() || change_head(&state.pool, db).await? != before {
        return Ok(Restamp::Committer);
    }
    Ok(match schema {
        Some(_) => Restamp::Nothing,
        None => Restamp::NoSchema,
    })
}

/// The change log's end and identity, or `None` when the database has no head
/// to compare (created before the change log).
async fn change_head(pool: &sqlx::PgPool, db: &str) -> Result<Option<(i64, String)>, RtDbError> {
    let schema_name = crate::ddl::pg_schema(db);
    match sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT seq, log_id FROM \"{schema_name}\".change_head WHERE ok"
    )))
    .fetch_optional(pool)
    .await
    {
        Ok(head) => Ok(head),
        Err(err) if has_sql_state(&err, "42P01") => Ok(None),
        Err(err) => Err(err.into()),
    }
}

/// True when `anon_id` owns a file or a restampable row in `db`.
async fn has_footprint(
    pool: &sqlx::PgPool,
    db: &str,
    schema: Option<&crate::schema::SchemaDef>,
    anon_id: &str,
) -> Result<bool, RtDbError> {
    let schema_name = crate::ddl::pg_schema(db);
    let files: Result<bool, sqlx::Error> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM \"{schema_name}\".\"storage\" WHERE \"owner_id\" = $1)"
    )))
    .bind(anon_id)
    .fetch_one(pool)
    .await;
    match files {
        // Files need the committer too: starting it upgrades a storage table
        // from an earlier release, which the owner swap depends on. So does a
        // table too old to be asked (42703, no `owner_id`).
        Ok(true) => return Ok(true),
        Ok(false) => {}
        Err(err) if has_sql_state(&err, "42P01") => {}
        Err(err) if has_sql_state(&err, "42703") => return Ok(true),
        Err(err) => return Err(err.into()),
    }
    let Some(schema) = schema else {
        return Ok(false);
    };
    for (table_name, table) in &schema.tables {
        let fields = principal_bearing_fields(table);
        if fields.is_empty() {
            continue;
        }
        let (predicate, binds) = principal_predicate(table, &fields);
        let sql = format!(
            "SELECT EXISTS (SELECT 1 FROM \"{schema_name}\".\"{}\" WHERE {predicate})",
            crate::ddl::pg_table(table_name)
        );
        let mut query = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql));
        for _ in 0..binds {
            query = query.bind(anon_id);
        }
        if query.fetch_one(pool).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Full-instance merge outcome across every database plus the auth/storage
/// steps. Returned by `POST /admin/merge-users` and logged by the OAuth
/// callback hook (Tasks 4–5).
#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeReport {
    pub dbs: BTreeMap<String, MergeDbResult>,
    pub storage_repointed: u64,
    pub sessions_repointed: u64,
    pub anon_deleted: bool,
}

/// Which registered databases [`merge_users`] walks: all of them, always, in
/// a server build. Tests share one Postgres and a merge starts a database's
/// scheduler in the calling process, so test builds can narrow it. No
/// environment variable or request may set this.
#[derive(Clone, Debug, Default)]
pub struct MergeScope(Option<Arc<Mutex<BTreeSet<String>>>>);

impl MergeScope {
    /// Only the registered databases also named in `names`, read at merge time.
    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn limited_to(names: Arc<Mutex<BTreeSet<String>>>) -> Self {
        Self(Some(names))
    }

    fn narrow(&self, registered: &mut Vec<String>) {
        if let Some(names) = &self.0 {
            let names = names.lock().unwrap_or_else(PoisonError::into_inner);
            registered.retain(|db| names.contains(db));
        }
    }
}

/// Anon→real merge, crash-safe by ordering (spec §"Merge order"):
/// 0. the enqueuer of scheduled jobs and workflow runs, per db, before the
///    re-stamp so it catches rows a job wrote under the old identity;
/// 1. document re-stamps per db, each inside that db's committer turn. A db
///    with nothing of the anon user's and no running committer is not
///    submitted, so no committer is started for it;
/// 2. storage blob owner swap per db (direct SQL — storage bypasses the
///    committer by design);
/// 3. session re-point (`UPDATE ... SET user_id`, NOT delete — an open WS or
///    stored SDK token promotes to the real principal on its next op);
/// 4. steps 0 to 2 again, for what a guest write committed before the
///    re-point ([`DbMerge`] also copies the guest's idempotency keys);
/// 5. guarded anon-row delete (`AND anonymous = TRUE` makes re-runs inert).
///
/// Any interruption is recovered by signing in again: every step is
/// idempotent and `/begin` re-records the binding while the anon row exists.
pub async fn merge_users(
    state: &Arc<crate::AppState>,
    anon_id: &str,
    real_id: &str,
) -> Result<MergeReport, RtDbError> {
    // Self-merge refusal: the admin path takes caller-supplied ids, and an
    // anon==real merge would re-stamp docs to the target then delete the
    // target row itself.
    if anon_id == real_id {
        return Err(RtDbError::bad_request(
            "anon and real user ids must differ; refusing self-merge",
        ));
    }

    // Guard: the source row must exist and be anonymous. This refuses admin
    // mistakes (real→real). A missing row is a completed merge (or none ever
    // started), not an error — the OAuth callback hook must be able to re-fire
    // after a crash between the guarded delete and its reply.
    let row: Option<(bool,)> =
        sqlx::query_as("SELECT anonymous FROM rtdb_auth.users WHERE id = $1")
            .bind(anon_id)
            .fetch_optional(&state.pool)
            .await?;
    match row {
        Some((true,)) => {}
        Some((false,)) => {
            return Err(RtDbError::bad_request(
                "source user is not anonymous; refusing merge",
            ));
        }
        None => {
            tracing::info!(anon_id, "merge: anonymous user not found; nothing to do");
            return Ok(MergeReport::default());
        }
    }

    // Guard: the target must exist before anything is restamped. Restamping to
    // an unknown id commits per db and leaves the docs owned by a principal
    // that can never authenticate (RT-236).
    let target: Option<(Option<String>, bool)> =
        sqlx::query_as("SELECT email, anonymous FROM rtdb_auth.users WHERE id = $1")
            .bind(real_id)
            .fetch_optional(&state.pool)
            .await?;
    let Some((email, anonymous)) = target else {
        return Err(RtDbError::not_found(
            "target user not found; refusing merge",
        ));
    };
    // The identity the anon user's jobs and runs fire as from now on.
    let enqueuer = crate::auth::EnqueuerIdentity {
        user_id: real_id.to_string(),
        email,
        anonymous,
    };

    let mut report = MergeReport::default();
    let mut dbs = crate::db::list_databases(&state.pool).await?;
    state.config.merge_scope.narrow(&mut dbs);
    // Skip registry rows whose backing schema is gone before touching the
    // committer. Such rows leak from aborted runs (RAII never fires on
    // SIGKILL) or from a schema dropped outside `delete-db`, and per stale
    // row the loop would otherwise spawn a committer whose ensure-table DDL
    // fails against the missing schema — and whose arm surfaces the raw
    // undefined_table on `meta` as INTERNAL (not NotFound), which the
    // `database_exists` guard below then propagates as a real merge failure.
    // A schema-less db holds no documents and no storage rows, so skipping
    // here is semantically identical to the NotFound / undefined-table
    // tolerations inside the loop. One bulk schemata probe keeps the check
    // to a single round trip for the whole registry.
    let live_schemas: std::collections::HashSet<String> = if dbs.is_empty() {
        Default::default()
    } else {
        let physical: Vec<String> = dbs.iter().map(|d| crate::ddl::pg_schema(d)).collect();
        sqlx::query_as(
            "SELECT schema_name FROM information_schema.schemata WHERE schema_name = ANY($1)",
        )
        .bind(&physical)
        .fetch_all(&state.pool)
        .await?
        .into_iter()
        .map(|(s,)| s)
        .collect()
    };
    // RT-618: a quiesced database refuses its part. The others still merge,
    // and the session re-point and anon delete wait for a retry.
    let mut refused: Option<RtDbError> = None;
    dbs.retain(|db| live_schemas.contains(&crate::ddl::pg_schema(db)));
    let merge = DbMerge {
        state,
        anon_id,
        real_id,
        enqueuer: &enqueuer,
    };
    for db in &dbs {
        match merge.run(db, &mut report).await {
            Ok(()) => {}
            Err(err) if err.code == crate::error::ErrorCode::ReadOnly => refused = Some(err),
            Err(err) => return Err(err),
        }
    }
    if let Some(err) = refused {
        return Err(err);
    }

    let repointed = sqlx::query("UPDATE rtdb_auth.sessions SET user_id = $1 WHERE user_id = $2")
        .bind(real_id)
        .bind(anon_id)
        .execute(&state.pool)
        .await?;
    report.sessions_repointed = repointed.rows_affected();

    // A guest write can commit between a database's first pass and the
    // re-point. From the re-point on the committer refuses a write authorized
    // as the guest, so this pass finds the last of them. Any failure keeps the
    // guest row, so the merge can be run again.
    for db in &dbs {
        merge.run(db, &mut report).await?;
        // `run` looks for jobs before the committer turn, so a guest write
        // that was in flight at the re-point can enqueue one behind that look.
        merge.repoint_jobs(db).await?;
    }

    let deleted = sqlx::query("DELETE FROM rtdb_auth.users WHERE id = $1 AND anonymous = TRUE")
        .bind(anon_id)
        .execute(&state.pool)
        .await?;
    report.anon_deleted = deleted.rows_affected() == 1;

    Ok(report)
}

/// One database's part of a merge. [`merge_users`] runs it before and again
/// after the session re-point, so every step must be idempotent.
struct DbMerge<'a> {
    state: &'a Arc<crate::AppState>,
    anon_id: &'a str,
    real_id: &'a str,
    enqueuer: &'a crate::auth::EnqueuerIdentity,
}

impl DbMerge<'_> {
    /// Hands the guest's jobs and workflow runs in `db` to the target. `false`
    /// when the database was dropped meanwhile.
    async fn repoint_jobs(&self, db: &str) -> Result<bool, RtDbError> {
        let pool = &self.state.pool;
        match repoint_enqueuers(pool, db, self.anon_id, self.enqueuer).await {
            Ok(0) => Ok(true),
            Ok(rows) => {
                tracing::info!(db = %db, rows, "merge: re-homed jobs and workflow runs");
                Ok(true)
            }
            Err(err) if err.code == crate::error::ErrorCode::ReadOnly => Err(err),
            Err(err) => match crate::db::database_exists(pool, db).await {
                Ok(false) => Ok(false),
                Ok(true) | Err(_) => Err(err),
            },
        }
    }

    /// Adds what moved to `report`. `READ_ONLY` means a quiesced database
    /// refused its part.
    async fn run(&self, db: &str, report: &mut MergeReport) -> Result<(), RtDbError> {
        let Self {
            state,
            anon_id,
            real_id,
            ..
        } = *self;
        if !self.repoint_jobs(db).await? {
            return Ok(());
        }
        let restamp = match restamp_needed(state, db, anon_id).await {
            Ok(Restamp::Committer) => {
                state
                    .realtime
                    .committers
                    .merge_users(db, anon_id, real_id)
                    .await
            }
            Ok(Restamp::Nothing) => Ok(MergeDbResult::default()),
            // Falls through to the owner swap, as the committer's answer does.
            Ok(Restamp::NoSchema) => Err(RtDbError::not_found("no schema pushed")),
            // A failed check aborts like a failed scan, whatever its code.
            Err(err) => match crate::db::database_exists(&state.pool, db).await {
                Ok(false) => return Ok(()),
                Ok(true) | Err(_) => return Err(err),
            },
        };
        match restamp {
            Ok(res) => add_result(report, db, res),
            // A registered db with no pushed schema (`NotFound` from the
            // committer arm's schema load) has no doc restamp to run — but it
            // can still hold storage blobs (uploads need no schema), so fall
            // through to the owner swap below.
            Err(err) if err.code == crate::error::ErrorCode::NotFound => {}
            Err(err) if err.code == crate::error::ErrorCode::ReadOnly => return Err(err),
            Err(err) => match crate::db::database_exists(&state.pool, db).await {
                // Db still there: a real merge failure — propagate.
                Ok(true) => return Err(err),
                // Db gone mid-flight: not a merge failure; fall through to
                // the storage swap (42P01-tolerated on the dropped schema).
                Ok(false) => tracing::warn!(
                    db = %db,
                    error = %err,
                    "merge: doc restamp failed on a db that no longer exists; skipping"
                ),
                // The existence check itself failed: over-approximate to
                // "db exists" so the original error propagates instead of
                // being dropped right before the irreversible later steps.
                Err(check) => {
                    tracing::warn!(db = %db, error = %check, "merge: db existence check failed");
                    return Err(err);
                }
            },
        }

        // A quiesced database takes no retry and the keys live for minutes, so
        // its refusal here does not hold the merge back.
        match copy_idempotency_keys(&state.pool, db, anon_id, real_id).await {
            Ok(_) => {}
            Err(err) if err.code == crate::error::ErrorCode::ReadOnly => {}
            Err(err) => match crate::db::database_exists(&state.pool, db).await {
                Ok(false) => {}
                Ok(true) | Err(_) => return Err(err),
            },
        }

        // Storage owner swap. The table is lazy-created; a db with no uploads
        // yet has no relation — treat undefined_table (42P01) as zero rows.
        match repoint_blobs(&state.pool, db, anon_id, real_id).await {
            Ok(rows) => report.storage_repointed += rows,
            Err(err) if err.code == crate::error::ErrorCode::ReadOnly => return Err(err),
            Err(err) => match crate::db::database_exists(&state.pool, db).await {
                Ok(true) => return Err(err),
                Ok(false) => tracing::warn!(
                    db = %db,
                    error = %err,
                    "merge: storage owner swap failed on a db that no longer exists; skipping"
                ),
                // Same over-approximation as the doc-restamp branch: never
                // drop a real error with the anon delete still ahead.
                Err(check) => {
                    tracing::warn!(db = %db, error = %err, "merge: db existence check failed");
                    return Err(check);
                }
            },
        }
        Ok(())
    }
}

/// Adds one pass's restamp counts for `db`, listing each conflict once.
fn add_result(report: &mut MergeReport, db: &str, result: MergeDbResult) {
    let total = report.dbs.entry(db.to_string()).or_default();
    for (table, rows) in result.tables {
        *total.tables.entry(table).or_default() += rows;
    }
    for conflict in result.conflicts {
        let listed = total
            .conflicts
            .iter()
            .any(|c| c.table == conflict.table && c.id == conflict.id);
        if !listed {
            total.conflicts.push(conflict);
        }
    }
}

/// Copies `anon_id`'s live idempotency keys in `db` to `real_id`, so a keyed
/// retry under the re-pointed session replays instead of running again. The
/// originals stay for a retry that arrives first and go with the TTL sweep. A
/// live key of the real user wins a clash.
async fn copy_idempotency_keys(
    pool: &sqlx::PgPool,
    db: &str,
    anon_id: &str,
    real_id: &str,
) -> Result<u64, RtDbError> {
    // The committer's key is the JSON text `[null, user_id, key]`.
    let prefix = |user: &str| format!("[null,{},", serde_json::Value::from(user));
    let (from, to) = (prefix(anon_id), prefix(real_id));
    let table = format!("\"{}\".mutation_cache_v2", crate::ddl::pg_schema(db));
    let (_, generation) = crate::db::quiesce_admission(pool, db).await?;
    let now = crate::db::now_ms();
    let absent = |err: &sqlx::Error| is_undefined_table(err) || has_sql_state(err, "42703");
    let holds: Result<bool, sqlx::Error> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {table} \
         WHERE starts_with(mut_id, $1) AND expires_at > $2)"
    )))
    .bind(&from)
    .bind(now)
    .fetch_one(pool)
    .await;
    match holds {
        Ok(true) => {}
        Ok(false) => return Ok(0),
        Err(err) if absent(&err) => return Ok(0),
        Err(err) => return Err(err.into()),
    }
    let mut tx = pool.begin().await?;
    crate::txn::lock_quiesce_fenced(&mut tx, db, generation, false).await?;
    let copied = sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {table} AS kept (mut_id, result, expires_at, payload_hash) \
         SELECT $2::text || substr(mut_id, length($1::text) + 1), result, expires_at, payload_hash \
         FROM {table} WHERE starts_with(mut_id, $1) AND expires_at > $3 \
         ON CONFLICT (mut_id) DO UPDATE SET result = excluded.result, \
         expires_at = excluded.expires_at, payload_hash = excluded.payload_hash \
         WHERE kept.expires_at <= $3"
    )))
    .bind(&from)
    .bind(&to)
    .bind(now)
    .execute(&mut *tx)
    .await;
    match copied {
        Ok(done) => {
            tx.commit().await?;
            Ok(done.rows_affected())
        }
        Err(err) if absent(&err) => Ok(0),
        Err(err) => Err(err.into()),
    }
}

/// Hands the scheduled jobs and workflow runs `anon_id` enqueued in `db` to
/// `target`, whatever their status, fenced against quiesce like
/// [`repoint_blobs`]. A database holding none is not touched.
async fn repoint_enqueuers(
    pool: &sqlx::PgPool,
    db: &str,
    anon_id: &str,
    target: &crate::auth::EnqueuerIdentity,
) -> Result<u64, RtDbError> {
    let schema_name = crate::ddl::pg_schema(db);
    let (_, generation) = crate::db::quiesce_admission(pool, db).await?;
    let mut held = Vec::new();
    for table in ["scheduled_txns", "workflows"] {
        let owns: Result<bool, sqlx::Error> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM \"{schema_name}\".{table} \
             WHERE enqueuer->>'user_id' = $1)"
        )))
        .bind(anon_id)
        .fetch_one(pool)
        .await;
        match owns {
            Ok(true) => held.push(table),
            Ok(false) => {}
            // No table yet, or one older than the column.
            Err(err) if is_undefined_table(&err) || has_sql_state(&err, "42703") => {}
            Err(err) => return Err(err.into()),
        }
    }
    if held.is_empty() {
        return Ok(0);
    }
    let identity = serde_json::to_value(target).map_err(|err| {
        tracing::error!(error = %err, db, "failed to serialize merge enqueuer");
        RtDbError::internal("failed to merge users")
    })?;
    let mut tx = pool.begin().await?;
    crate::txn::lock_quiesce_fenced(&mut tx, db, generation, false).await?;
    let mut rows = 0;
    for table in held {
        rows += sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE \"{schema_name}\".{table} SET enqueuer = $1 \
             WHERE enqueuer->>'user_id' = $2"
        )))
        .bind(&identity)
        .bind(anon_id)
        .execute(&mut *tx)
        .await?
        .rows_affected();
    }
    tx.commit().await?;
    Ok(rows)
}

/// Re-homes `anon_id`'s blobs in `db` to `real_id`, fenced against quiesce
/// (RT-618). A database holding none of them is not touched, quiesced or not.
async fn repoint_blobs(
    pool: &sqlx::PgPool,
    db: &str,
    anon_id: &str,
    real_id: &str,
) -> Result<u64, RtDbError> {
    let schema_name = crate::ddl::pg_schema(db);
    let (_, generation) = crate::db::quiesce_admission(pool, db).await?;
    let owns: Result<bool, sqlx::Error> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM \"{schema_name}\".\"storage\" WHERE \"owner_id\" = $1)"
    )))
    .bind(anon_id)
    .fetch_one(pool)
    .await;
    match owns {
        Ok(true) => {}
        Ok(false) => return Ok(0),
        Err(err) if is_undefined_table(&err) => return Ok(0),
        Err(err) => return Err(err.into()),
    }
    let mut tx = pool.begin().await?;
    crate::txn::lock_quiesce_fenced(&mut tx, db, generation, false).await?;
    let swapped = sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"{schema_name}\".\"storage\" SET \"owner_id\" = $1 WHERE \"owner_id\" = $2"
    )))
    .bind(real_id)
    .bind(anon_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(swapped.rows_affected())
}

/// Postgres `undefined_table` (42P01): the per-db storage relation does not
/// exist yet (lazy-created on first upload).
fn is_undefined_table(err: &sqlx::Error) -> bool {
    has_sql_state(err, "42P01")
}

fn has_sql_state(err: &sqlx::Error, state: &str) -> bool {
    err.as_database_error()
        .is_some_and(|d| d.code().is_some_and(|c| c == state))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn table(fields: &[(&str, FieldType)]) -> TableDef {
        let mut map = BTreeMap::new();
        for (name, ty) in fields {
            map.insert((*name).to_string(), ty.clone());
        }
        TableDef {
            constraints: std::collections::BTreeMap::new(),
            defaults: std::collections::BTreeMap::new(),
            computed: std::collections::BTreeMap::new(),
            fields: map,
            indexes: vec![],
            owner_field: None,
            collaborators_field: None,
            authorize: None,

            soft_delete: false,
            ttl: None,
            updated_at_field: None,
            auto_increment_field: None,

            ..Default::default()
        }
    }

    fn user_marker() -> serde_json::Value {
        json!({ "$user": true })
    }

    #[test]
    fn derives_owner_and_collaborators_fields() {
        let mut def = table(&[
            ("owner", FieldType::String),
            (
                "editors",
                FieldType::Array {
                    element: Box::new(FieldType::String),
                },
            ),
        ]);
        def.owner_field = Some("owner".into());
        def.collaborators_field = Some("editors".into());
        let fields = principal_bearing_fields(&def);
        assert_eq!(fields.len(), 2);
        assert!(fields.contains(&PrincipalField {
            field: "owner".into(),
            kind: FieldKind::Scalar
        }));
        assert!(fields.contains(&PrincipalField {
            field: "editors".into(),
            kind: FieldKind::Array
        }));
    }

    #[test]
    fn walks_authorize_across_all_variants_including_not_and_in() {
        let mut def = table(&[
            ("uid", FieldType::String),
            (
                "members",
                FieldType::Array {
                    element: Box::new(FieldType::String),
                },
            ),
            ("count", FieldType::Number),
        ]);
        def.authorize = Some(FilterExpr::And {
            exprs: vec![
                FilterExpr::Or {
                    exprs: vec![
                        FilterExpr::Eq {
                            field: "uid".into(),
                            value: user_marker(),
                        },
                        FilterExpr::Contains {
                            field: "members".into(),
                            value: user_marker(),
                        },
                    ],
                },
                FilterExpr::Not {
                    expr: Box::new(FilterExpr::In {
                        field: "uid".into(),
                        values: vec![json!("x"), user_marker()],
                    }),
                },
                FilterExpr::Neq {
                    field: "uid".into(),
                    value: user_marker(),
                },
            ],
        });
        // "uid" arrives from Eq/In/Neq — deduped; "members" from Contains.
        let fields = principal_bearing_fields(&def);
        assert_eq!(fields.len(), 2);
        assert!(
            fields
                .iter()
                .any(|f| f.field == "uid" && f.kind == FieldKind::Scalar)
        );
        assert!(
            fields
                .iter()
                .any(|f| f.field == "members" && f.kind == FieldKind::Array)
        );
    }

    #[test]
    fn skips_non_string_and_non_array_of_string_fields() {
        let mut def = table(&[
            ("count", FieldType::Number),
            (
                "flags",
                FieldType::Array {
                    element: Box::new(FieldType::Number),
                },
            ),
            ("uid", FieldType::String),
        ]);
        def.authorize = Some(FilterExpr::Eq {
            field: "count".into(),
            value: user_marker(),
        });
        def.owner_field = Some("flags".into()); // declared wrongly; must be skipped
        def.collaborators_field = Some("uid".into()); // declared wrongly; scalar field
        let fields = principal_bearing_fields(&def);
        // "flags" (array of number) skipped; "uid" as collaboratorsField on a
        // scalar string field degrades to Scalar (a scalar swap is the only
        // sound rewrite); "count" skipped.
        assert!(
            fields
                .iter()
                .any(|f| f.field == "uid" && f.kind == FieldKind::Scalar)
        );
        assert!(!fields.iter().any(|f| f.field == "count"));
        assert!(!fields.iter().any(|f| f.field == "flags"));
    }

    #[test]
    fn rewrite_swaps_scalar_and_array_elements_only_for_anon() {
        let fields = vec![
            PrincipalField {
                field: "owner".into(),
                kind: FieldKind::Scalar,
            },
            PrincipalField {
                field: "editors".into(),
                kind: FieldKind::Array,
            },
        ];
        let mut doc = serde_json::Map::new();
        doc.insert("owner".into(), json!("user_anon"));
        doc.insert("editors".into(), json!(["user_other", "user_anon"]));
        doc.insert("title".into(), json!("user_anon")); // not principal-bearing: untouched
        let changed = rewrite_doc(&mut doc, &fields, "user_anon", "user_real");
        assert!(changed);
        assert_eq!(doc["owner"], json!("user_real"));
        assert_eq!(doc["editors"], json!(["user_other", "user_real"]));
        assert_eq!(doc["title"], json!("user_anon"));
    }

    #[test]
    fn rewrite_dedupes_real_already_present_and_reports_no_change() {
        let fields = vec![PrincipalField {
            field: "editors".into(),
            kind: FieldKind::Array,
        }];
        let mut doc = serde_json::Map::new();
        doc.insert("editors".into(), json!(["user_real", "user_anon"]));
        assert!(rewrite_doc(&mut doc, &fields, "user_anon", "user_real"));
        assert_eq!(doc["editors"], json!(["user_real"]));

        let mut untouched = serde_json::Map::new();
        untouched.insert("editors".into(), json!(["user_other"]));
        assert!(!rewrite_doc(
            &mut untouched,
            &fields,
            "user_anon",
            "user_real"
        ));
    }
}
