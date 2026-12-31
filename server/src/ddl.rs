//! Schema-to-Postgres DDL compilation. A pushed `SchemaDef` compiles to typed
//! table DDL — one typed column per indexed field plus the `doc` jsonb column —
//! and `CREATE [UNIQUE] INDEX` (optionally partial via a `where` predicate), plus
//! the generated tsvector and vector columns for `search`/`vector` indexes.
//! Identifier quoting and the 63-byte physical-name cap live here: every
//! identifier is validated and double-quoted, every value is bound via `$n`.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};

use sqlx::{AssertSqlSafe, PgPool};

use crate::db::{database_exists, load_schema, validate_db_name};
use crate::error::RtDbError;
use crate::query::compile_filter_literal;
use crate::schema::{
    FieldType, IndexDef, SchemaDef, SchemaDefExt, TableDef, indexed_column_type,
    validate_filter_expr_fields, validate_value,
};

/// The text-search configuration of a search index that declares no
/// `language`. The generated column and every query over it must name the same
/// one, never the cluster's `default_text_search_config`.
pub(crate) const DEFAULT_SEARCH_LANGUAGE: &str = "english";

pub fn pg_table(user_table: &str) -> String {
    format!("t_{}", user_table.to_lowercase())
}

pub fn pg_col(field: &str) -> String {
    format!("f_{}", field.to_lowercase())
}

/// Physical name of a search index's generated `tsvector` column. Columns are
/// table-scoped (no table prefix needed), so `s_` + the lowercased index name
/// stays well within Postgres's 63-byte identifier limit.
pub fn pg_search_col(index_name: &str) -> String {
    format!("s_{}", index_name.to_lowercase())
}

/// Physical name of a vector index's `vector(N)` column. Table-scoped, so `v_`
/// + the lowercased index name stays within Postgres's 63-byte identifier limit.
pub fn pg_vector_col(index_name: &str) -> String {
    format!("v_{}", index_name.to_lowercase())
}

/// Physical name of an index (`prefix` is `i`, or `tg` for a search index's
/// trigram twin), cut to Postgres's 63-byte identifier limit the way the server
/// cuts it in DDL, so it also compares equal to the catalog's copy.
pub(crate) fn pg_index_name(prefix: &str, table: &str, index: &str) -> String {
    let mut name = format!("{prefix}_{table}_{index}").to_lowercase();
    name.truncate(63);
    name
}

/// An index `schema` declares, as it should exist physically.
struct WantedIndex {
    table: String,
    prefix: &'static str,
    index: String,
    name: String,
    unique: bool,
    /// Key columns, without the `created_at` tiebreaker.
    columns: Vec<String>,
}

impl WantedIndex {
    /// True when `actual` is this index under another table's name.
    fn matches(&self, name: &str, unique: bool, columns: &[String]) -> bool {
        let suffix = format!("_{}", self.index);
        // `tg_` + table + `_` + index can be one byte over the limit.
        let cut = name.len() == 63 && name.ends_with(&suffix[..suffix.len() - 1]);
        name.starts_with(&format!("{}_", self.prefix))
            && (name.ends_with(&suffix) || cut)
            && unique == self.unique
            && columns == self.columns.as_slice()
    }
}

fn wanted_indexes(schema: &SchemaDef) -> Vec<WantedIndex> {
    let mut wanted = Vec::new();
    for (table_name, table) in &schema.tables {
        for index in &table.indexes {
            let fields = || index.fields.iter().map(|f| pg_col(f)).collect();
            let columns = if index.search {
                vec![pg_search_col(&index.name)]
            } else if index.vector.is_some() {
                vec![pg_vector_col(&index.name)]
            } else {
                fields()
            };
            let mut push = |prefix, unique, columns| {
                wanted.push(WantedIndex {
                    table: pg_table(table_name),
                    prefix,
                    index: index.name.to_lowercase(),
                    name: pg_index_name(prefix, table_name, &index.name),
                    unique,
                    columns,
                });
            };
            let unique = index.unique && !index.search && index.vector.is_none();
            push("i", unique, columns);
            // Claimed whatever `trgm` says: a schema stored before the flag
            // existed can have the twin while declaring it off.
            if index.search {
                push("tg", false, fields());
            }
        }
    }
    // `by_email` claims its index before `email` can take it on the suffix.
    wanted.sort_by_key(|w| std::cmp::Reverse(w.index.len()));
    wanted
}

/// Logs a kept surplus index the first time this process sees it.
fn warn_surplus_index(pg_schema_name: &str, table: &str, name: &str) {
    static SEEN: OnceLock<Mutex<HashSet<(String, String)>>> = OnceLock::new();
    let first = SEEN
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert((pg_schema_name.to_string(), name.to_string()));
    if first {
        tracing::warn!(
            schema = %pg_schema_name,
            index = %name,
            table = %table,
            "index is not declared by the schema; left in place"
        );
    }
}

/// Renames the indexes of `schema`'s tables to the names derived from their
/// current table. A surplus server-named index is dropped only when it does
/// harm: its name is one `schema` or `target` needs, or it is a unique index
/// over `f_` columns, which enforces a constraint no longer declared. `target`
/// is the schema the running push, migrate or restore arrives at.
/// `renameTable` moves a table but not its indexes, and earlier versions left
/// them that way, where they block the old table name from being declared again
/// and escape `dropIndex`.
pub(crate) async fn sync_index_names(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    schema: &SchemaDef,
    target: &SchemaDef,
) -> Result<(), RtDbError> {
    let tables: Vec<String> = schema.tables.keys().map(|t| pg_table(t)).collect();
    let mut actual: Vec<(String, String, bool, Vec<String>)> = sqlx::query_as(
        "SELECT t.relname::text, c.relname::text, i.indisunique, \
                array_agg(coalesce(a.attname::text, '') ORDER BY k.n) \
         FROM pg_catalog.pg_index i \
         JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid \
         JOIN pg_catalog.pg_class t ON t.oid = i.indrelid \
         JOIN pg_catalog.pg_namespace ns ON ns.oid = t.relnamespace \
         CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, n) \
         LEFT JOIN pg_catalog.pg_attribute a \
             ON a.attrelid = t.oid AND a.attnum = k.attnum \
         WHERE ns.nspname = $1 AND t.relname = ANY($2) AND NOT i.indisprimary \
         GROUP BY t.relname, c.relname, i.indisunique",
    )
    .bind(pg_schema_name)
    .bind(&tables)
    .fetch_all(&mut **tx)
    .await?;
    actual.retain(|(_, name, ..)| name.starts_with("i_") || name.starts_with("tg_"));
    // The server appends `created_at` to non-unique indexes only.
    for (_, _, unique, columns) in &mut actual {
        if !*unique {
            columns.retain(|c| c != "created_at");
        }
    }

    let wanted = wanted_indexes(schema);
    // Index names are per Postgres schema. A final schema cannot declare one
    // twice, but a step in the middle of a migration can.
    let mut owners: HashMap<&str, &str> = HashMap::new();
    for want in wanted.iter().filter(|w| w.prefix == "i") {
        if owners
            .insert(&want.name, &want.table)
            .is_some_and(|other| other != want.table)
        {
            return Err(RtDbError::bad_request(format!(
                "index '{}' would share its physical name with another table's index; \
                 drop that table or index earlier in the batch",
                want.index
            )));
        }
    }
    let mut claimed: HashMap<usize, &str> = HashMap::new();
    let mut targets: HashSet<&str> = HashSet::new();
    for want in &wanted {
        if let Some(at) = actual
            .iter()
            .position(|(t, name, ..)| *t == want.table && *name == want.name)
        {
            claimed.insert(at, &want.name);
            targets.insert(&want.name);
        }
    }
    for want in &wanted {
        if targets.contains(want.name.as_str()) {
            continue;
        }
        let found = actual.iter().enumerate().position(|(at, a)| {
            !claimed.contains_key(&at) && a.0 == want.table && want.matches(&a.1, a.2, &a.3)
        });
        if let Some(at) = found {
            claimed.insert(at, &want.name);
            targets.insert(&want.name);
        }
    }

    let needed: HashSet<String> = wanted_indexes(target)
        .into_iter()
        .map(|w| w.name)
        .chain(wanted.iter().map(|w| w.name.clone()))
        .collect();

    let mut renames: Vec<(&str, &str)> = Vec::new();
    for (at, (table, name, unique, columns)) in actual.iter().enumerate() {
        match claimed.get(&at) {
            Some(target) if *target != name.as_str() => renames.push((name, target)),
            Some(_) => {}
            // Surplus only once every declared index on the table is accounted
            // for, so a failed match never takes a live constraint with it.
            None => {
                let accounted = wanted
                    .iter()
                    .filter(|w| w.table == *table && w.prefix == "i")
                    .all(|w| targets.contains(w.name.as_str()));
                let constrains =
                    *unique && !columns.is_empty() && columns.iter().all(|c| c.starts_with("f_"));
                if accounted && (needed.contains(name) || constrains) {
                    tracing::warn!(index = %name, table = %table, "dropping undeclared index");
                    sqlx::query(AssertSqlSafe(format!(
                        "DROP INDEX \"{pg_schema_name}\".\"{name}\""
                    )))
                    .execute(&mut **tx)
                    .await?;
                } else {
                    warn_surplus_index(pg_schema_name, table, name);
                }
            }
        }
    }
    // Through temporary names: two tables' indexes may hold each other's.
    for (n, (from, _)) in renames.iter().enumerate() {
        rename_index(tx, pg_schema_name, from, &format!("rtdb_ix_tmp_{n}")).await?;
    }
    for (n, (_, to)) in renames.iter().enumerate() {
        rename_index(tx, pg_schema_name, &format!("rtdb_ix_tmp_{n}"), to).await?;
    }
    Ok(())
}

async fn rename_index(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    from: &str,
    to: &str,
) -> Result<(), RtDbError> {
    sqlx::query(AssertSqlSafe(format!(
        "ALTER INDEX \"{pg_schema_name}\".\"{from}\" RENAME TO \"{to}\""
    )))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub fn pg_schema(db: &str) -> String {
    format!("db_{db}")
}

/// Frees the relation name a table is about to take. Postgres names a primary
/// key's index `t_<table>_pkey` in the same namespace as the tables, so table
/// `x`'s key holds the name table `x_pkey` needs. Nothing refers to the key by
/// name.
pub(crate) async fn free_table_name(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    table_name: &str,
) -> Result<(), RtDbError> {
    let wanted = pg_table(table_name);
    let holder: Option<i64> = sqlx::query_scalar(
        "SELECT c.oid::bigint FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace ns ON ns.oid = c.relnamespace \
         WHERE ns.nspname = $1 AND c.relname = $2 AND c.relkind = 'i'",
    )
    .bind(pg_schema_name)
    .bind(&wanted)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some(oid) = holder {
        rename_index(tx, pg_schema_name, &wanted, &format!("pk_{oid}")).await?;
    }
    Ok(())
}

/// Whether a partial-index predicate reads `field`.
fn predicate_reads(pred: &crate::query::FilterExpr, field: &str) -> bool {
    let mut renamed = pred.clone();
    // No field can be named "", so a rewrite shows as a difference.
    par_rt_db_core::engine::rename_filter_fields(&mut renamed, field, "");
    renamed != *pred
}

/// Adds every partial index of `table` whose predicate reads `field`.
fn drop_indexes_reading(
    drop: &mut Vec<(String, String)>,
    table_name: &str,
    table: &TableDef,
    field: &str,
) {
    for index in &table.indexes {
        let entry = (table_name.to_string(), index.name.clone());
        let reads = index
            .r#where
            .as_ref()
            .is_some_and(|pred| predicate_reads(pred, field));
        if reads && !drop.contains(&entry) {
            drop.push(entry);
        }
    }
}

/// Shared tail for the per-module `ensure_table` functions (QA-007): one
/// validate + one `AssertSqlSafe` execute per bare-DDL statement, so the
/// SQL-invariant checklist has a single enforcement point instead of six.
/// `qualified_ddl` may interpolate only the validated schema prefix
/// (`pg_schema(db)`); statements that bind values stay direct `sqlx::query`
/// calls after this helper has validated for the module.
pub(crate) async fn ensure_module_table(
    pool: &PgPool,
    db: &str,
    qualified_ddl: String,
) -> Result<(), RtDbError> {
    validate_db_name(db)?;
    sqlx::query(AssertSqlSafe(qualified_ddl))
        .execute(pool)
        .await?;
    Ok(())
}

/// Independent request-path initialization sets. Startup ensures bypass this memo.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SideTableGuard {
    Scheduler,
    Workflows,
    Storage,
    ChangeLog,
    SchemaHistory,
}

type GuardKey = (SideTableGuard, String, usize);
/// Identity is a WEAK handle on the pool's shared options allocation: the
/// address distinguishes pools (clones share one allocation; distinct pools
/// don't) while the weak reference never keeps the pool — or its lease
/// connections, and therefore its session advisory locks — alive. When the
/// pool drops, the dead entry is pruned on the next cold call for that key
/// (its address may then be reused by the allocator). Production never
/// closes the process-lifetime main pool; test and lease pools that drop
/// release everything through this prune instead of being retained.
type GuardEntry = (
    std::sync::Weak<sqlx::postgres::PgConnectOptions>,
    Arc<tokio::sync::OnceCell<()>>,
);
static ENSURE_REGISTRY: OnceLock<Mutex<HashMap<GuardKey, GuardEntry>>> = OnceLock::new();

/// Single-flight successful initialization per module, database and pool.
/// Initialization is never retained on failure or cancellation — the next
/// caller retries. Raw module ensures remain available to startup paths for
/// out-of-band table self-healing.
pub async fn ensure_side_table(
    guard: SideTableGuard,
    pool: &PgPool,
    db: &str,
) -> Result<(), RtDbError> {
    ensure_side_table_with(guard, pool, db, async {
        match guard {
            SideTableGuard::Scheduler => crate::scheduler::ensure_table(pool, db).await,
            SideTableGuard::Workflows => crate::workflows::ensure_table(pool, db).await,
            SideTableGuard::Storage => crate::storage::ensure_table(pool, db).await,
            SideTableGuard::ChangeLog => crate::change_log::ensure_table(pool, db).await,
            SideTableGuard::SchemaHistory => crate::schema_history::ensure_table(pool, db).await,
        }
    })
    .await
}

/// RT-015: evict every `ENSURE_REGISTRY` entry for `db` after its schema is
/// dropped. The registry memoizes a successful per-pool side-table init in a
/// process-wide cell keyed by `(guard, db, pool-options)`; delete-db drops
/// the schema (taking `schema_history` etc. with it), so a warm cell for the
/// dropped name would make the RECREATED db skip `ensure_table` and read a
/// missing table (500 on push-schema) until server restart. Called from the
/// drop-db lifecycle after the drop transaction commits.
pub fn evict_ensure_registry(db: &str) {
    let mut registry = ENSURE_REGISTRY
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    registry.retain(|(_, db_name, _), _| db_name != db);
}

async fn ensure_side_table_with(
    guard: SideTableGuard,
    pool: &PgPool,
    db: &str,
    initialize: impl std::future::Future<Output = Result<(), RtDbError>>,
) -> Result<(), RtDbError> {
    validate_db_name(db)?;
    let options = pool.connect_options();
    let key = (
        guard,
        db.to_string(),
        std::ptr::from_ref(options.as_ref()) as usize,
    );
    let cell = {
        let mut registry = ENSURE_REGISTRY
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let warm = registry
            .get(&key)
            .and_then(|(options, cell)| options.upgrade().map(|_| Arc::clone(cell)));
        match warm {
            Some(cell) => cell,
            None => {
                // Cold path: prune entries whose pool dropped (their options
                // address may be reused by the allocator), then insert fresh.
                registry.retain(|_, (options, _)| options.upgrade().is_some());
                Arc::clone(
                    &registry
                        .entry(key)
                        .or_insert_with(|| {
                            (
                                Arc::downgrade(&options),
                                Arc::new(tokio::sync::OnceCell::new()),
                            )
                        })
                        .1,
                )
            }
        }
    };
    cell.get_or_try_init(|| async {
        initialize.await?;
        Ok::<(), RtDbError>(())
    })
    .await?;
    Ok(())
}

/// Physical name of a table's auto-increment `SEQUENCE` (one per table that
/// declares `autoIncrementField`). `seq_` + the lowercased table name (capped
/// at 30 chars by `MAX_TABLE_NAME_LEN`) stays well within the 63-byte limit.
/// Standalone (not `OWNED BY` a column): the counter field needs no typed
/// column unless indexed, so the sequence outlives column changes and is
/// dropped explicitly by the destructive reconcile / migrate drop-table.
pub fn pg_sequence(table: &str) -> String {
    format!("seq_{}", table.to_lowercase())
}

/// ARC-007: compound index identifiers are built inline as
/// `i_{table}_{index}` / `tg_{table}_{index}` (push_schema and the destructive
/// reconcile), so their length budget is 2 + `MAX_TABLE_NAME_LEN` + 1 +
/// `MAX_INDEX_NAME_LEN` — exactly 63 at today's caps. Enforced at compile
/// time: raising either cap (a documented no-go) fails the build instead of
/// letting Postgres truncate two distinct index names into a collision.
const _: () = assert!(
    2 + crate::schema::MAX_TABLE_NAME_LEN + 1 + crate::schema::MAX_INDEX_NAME_LEN <= 63,
    "i_/tg_ compound index identifiers would exceed Postgres's 63-byte cap"
);

/// Creates the table's sequence when `autoIncrementField` is newly declared
/// (fresh table, declaration added, or declaration changed), then
/// repositions it past any stored values — an existing populated table that
/// gains a counter, or a re-added declaration after a migrate rename, must
/// not restart at 1 and collide with stored docs. Runs inside the caller's
/// transaction. No-op for tables without a declaration.
async fn apply_sequence(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    table_name: &str,
    old_table: Option<&TableDef>,
    new_table: &TableDef,
) -> Result<(), RtDbError> {
    let Some(field) = &new_table.auto_increment_field else {
        return Ok(());
    };
    let unchanged = old_table.is_some_and(|old| {
        old.auto_increment_field.as_deref() == new_table.auto_increment_field.as_deref()
    });
    if unchanged {
        return Ok(());
    }
    let seq_ident = pg_sequence(table_name);
    sqlx::query(AssertSqlSafe(format!(
        "CREATE SEQUENCE IF NOT EXISTS \"{pg_schema_name}\".\"{seq_ident}\""
    )))
    .execute(&mut **tx)
    .await?;
    reposition_sequence(tx, pg_schema_name, table_name, field).await?;
    Ok(())
}

/// Repositions the table's sequence so the next `nextval` is strictly past
/// every stored counter value AND strictly past the sequence's current next
/// value — forward-only, so importing an old snapshot into a database whose
/// sequence has consumed higher numbers can never hand out a value the
/// database already stores. `is_called` distinguishes a fresh sequence
/// (`last_value` = 1, never handed out) from one parked ON its last value.
pub(crate) async fn reposition_sequence(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    table_name: &str,
    field: &str,
) -> Result<(), RtDbError> {
    let table_ident = pg_table(table_name);
    let seq_ident = pg_sequence(table_name);
    // `field` is a validated identifier interpolated into a string literal
    // (same pattern as `backfill_expr`); the sequence/table idents come from
    // the validated `pg_*` helpers. `setval` takes the sequence name as a
    // regclass — a string literal of the double-quoted ident, NOT a quoted
    // identifier (which SQL would read as a table reference).
    let sql = format!(
        "SELECT setval('\"{pg_schema_name}\".\"{seq_ident}\"'::regclass, GREATEST( \
             COALESCE((SELECT max((doc->>'{field}')::bigint) \
                       FROM \"{pg_schema_name}\".\"{table_ident}\"), 0) + 1, \
             (SELECT last_value + CASE WHEN is_called THEN 1 ELSE 0 END \
              FROM \"{pg_schema_name}\".\"{seq_ident}\") \
         ), false)"
    );
    sqlx::query(AssertSqlSafe(sql)).execute(&mut **tx).await?;
    Ok(())
}

/// Union of every field referenced by any index on `table` that should get a
/// typed `f_` column. A btree or search index contributes all of its `fields`;
/// a vector index contributes only its `filter_fields` — its single vector
/// field is owned by the write-maintained `v_` column, not a typed column.
pub(crate) fn indexed_fields(table: &TableDef) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    for index in &table.indexes {
        if let Some(vec_spec) = &index.vector {
            for ff in &vec_spec.filter_fields {
                names.insert(ff.clone());
            }
        } else {
            for field_name in &index.fields {
                names.insert(field_name.clone());
            }
        }
    }
    names
}

fn field_type<'a>(table: &'a TableDef, field_name: &str) -> Result<&'a FieldType, RtDbError> {
    table.fields.get(field_name).ok_or_else(|| {
        RtDbError::internal(format!("index references unknown field '{field_name}'"))
    })
}

/// Backfill expression casting the document's JSON value for `field_name` to `pg_type`.
pub(crate) fn backfill_expr(pg_type: &str, field_name: &str) -> Result<String, RtDbError> {
    match pg_type {
        "text" => Ok(format!("(doc->>'{field_name}')")),
        "double precision" => Ok(format!("(doc->>'{field_name}')::float8")),
        "bigint" => Ok(format!("(doc->>'{field_name}')::bigint")),
        "boolean" => Ok(format!("(doc->>'{field_name}')::boolean")),
        other => Err(RtDbError::internal(format!(
            "unsupported backfill cast for pg type '{other}'"
        ))),
    }
}

/// Compares `old` to `new` and rejects any destructive change: a removed table,
/// a removed field, a changed field type (except a safe literal-union widening,
/// which is additive and allowed — see `schema::is_widening_of`), a removed
/// index, or a changed index field list. Errors name the offending table,
/// `table.field`, or index. The comparison itself is
/// `par_rt_db_core::engine::detect_destructive_changes` (ARC-004) — shared
/// with the Rust client's in-memory engine; this wrapper only translates the
/// core's plain `String` message into the server's `RtDbError` envelope.
fn detect_destructive_changes(old: &SchemaDef, new: &SchemaDef) -> Result<(), RtDbError> {
    par_rt_db_core::engine::detect_destructive_changes(old, new).map_err(RtDbError::bad_request)
}

/// Verifies every search-index `language` declared in `schema` names a real
/// Postgres text-search configuration (`pg_ts_config.cfgname`). The regconfig is
/// interpolated as a literal into `to_tsvector('<lang>'::regconfig, …)`, so a
/// typo must surface as a clear 400 here rather than a DDL-time 500. Format is
/// already gated by `schema::validate_structure`; this is the existence check.
async fn validate_search_languages(pool: &PgPool, schema: &SchemaDef) -> Result<(), RtDbError> {
    let wanted: HashSet<String> = schema
        .tables
        .values()
        .flat_map(|table| table.indexes.iter())
        .filter_map(|index| index.language.clone())
        .collect();
    if wanted.is_empty() {
        return Ok(());
    }
    let wanted_vec: Vec<String> = wanted.iter().cloned().collect();
    let known: HashSet<String> =
        sqlx::query_scalar::<_, String>("SELECT cfgname FROM pg_ts_config WHERE cfgname = ANY($1)")
            .bind(&wanted_vec)
            .fetch_all(pool)
            .await?
            .into_iter()
            .collect();
    let unknown: Vec<&str> = wanted
        .iter()
        .filter(|lang| !known.contains(*lang))
        .map(String::as_str)
        .collect();
    if unknown.is_empty() {
        Ok(())
    } else {
        Err(RtDbError::bad_request(format!(
            "unknown text-search language(s): {} (see pg_ts_config for available configs)",
            unknown.join(", ")
        )))
    }
}

/// Outcome of a schema push through the committer's gated path. `ddl_executed`
/// is false exactly when the pushed tables map already matched the committed
/// schema and the push short-circuited without opening a transaction — the
/// caller uses it to skip the per-push side effects (schema-history capture,
/// cross-replica cache invalidation) that would otherwise fire on every
/// no-op re-push.
pub(crate) struct PushOutcome {
    pub schema: SchemaDef,
    /// Tables whose live queries must re-run: rows backfilled, or the
    /// declaration (and with it possibly a row rule) changed.
    pub rerun: std::collections::BTreeSet<String>,
    pub ddl_executed: bool,
}

/// Refuses a new partial index whose `where` does not fit its fields, which
/// would fail valid writes. An index the database already holds is skipped, so
/// it can still re-push.
fn reject_unfit_index_where(
    previous: Option<&SchemaDef>,
    schema: &SchemaDef,
) -> Result<(), RtDbError> {
    for (table_name, table) in &schema.tables {
        let old = previous.and_then(|s| s.tables.get(table_name));
        for index in &table.indexes {
            let Some(pred) = &index.r#where else {
                continue;
            };
            if old.is_some_and(|t| t.indexes.iter().any(|i| i.name == index.name)) {
                continue;
            }
            compile_filter_literal(pred, table)
                .and_then(|_| validate_filter_expr_fields(pred, table, false, false))
                .map_err(|e| {
                    RtDbError::bad_request(format!(
                        "where of index '{}' on table '{table_name}' does not fit its fields: {}",
                        index.name, e.message
                    ))
                })?;
        }
    }
    Ok(())
}

/// Refuses an `authorize` rule that does not compile against its field types,
/// which would fail every user's scan. An index changes how a rule compiles, so
/// a table is skipped when its rule and fields are unchanged and either its
/// indexes are too or the rule already failed against the previous schema: a
/// database already holding such a rule can still re-push and add indexes.
fn reject_unfit_authorize(
    db: &str,
    previous: Option<&SchemaDef>,
    schema: &SchemaDef,
) -> Result<(), RtDbError> {
    let sample = crate::auth::PrincipalCtx {
        user_id: Some("sample".to_string()),
        email: Some("sample@example.com".to_string()),
        ..Default::default()
    };
    let compile_scan = |schema: &SchemaDef, table: &str| {
        let scan = crate::query::Query {
            table: table.to_string(),
            ..Default::default()
        };
        crate::query::compile_query(db, schema, &scan, &sample, false).map(drop)
    };
    for (name, table) in &schema.tables {
        if table.authorize.is_none() {
            continue;
        }
        let skip = previous.is_some_and(|previous| {
            previous.tables.get(name).is_some_and(|old| {
                old.authorize == table.authorize
                    && old.fields == table.fields
                    && (old.indexes == table.indexes || compile_scan(previous, name).is_err())
            })
        });
        if skip {
            continue;
        }
        if let Err(e) = compile_scan(schema, name) {
            return Err(RtDbError::bad_request(format!(
                "authorize on table '{name}' does not fit its fields: {}",
                e.message
            )));
        }
    }
    Ok(())
}

/// `schema` with every number in the form jsonb gives back.
pub(crate) fn as_stored(schema: &SchemaDef) -> Result<SchemaDef, RtDbError> {
    let round_trip = || {
        let mut value = serde_json::to_value(schema)?;
        par_rt_db_core::engine::to_stored_form(&mut value);
        serde_json::from_value(value)
    };
    round_trip().map_err(|e: serde_json::Error| {
        tracing::error!(error = %e, "failed to normalize schema");
        RtDbError::internal("failed to read schema")
    })
}

/// Shared pre-flight for both push entry points: validation, previous-schema
/// load, trgm grandfathering, destructive-change rejection — and the
/// unchanged-schema short-circuit. 2026-11-05 incident: clients re-pushing an
/// UNCHANGED schema re-issued the identical `ADD COLUMN IF NOT EXISTS` DDL
/// (each queuing on table locks), so a push whose tables map already matches
/// the committed schema now issues no DDL at all — no transaction, no
/// advisory-extension lock, no `meta` upsert. The exceptions are a trgm
/// search index and a stale `NOT NULL` (RT-669). Behavior-preserving: with
/// `previous == schema`, `apply_schema_additive` diffed out to zero
/// statements anyway; only idempotent no-ops are skipped. A number stored in
/// an int64 ttl field also needs the pass, to repair it.
enum PreparedPush {
    /// Matches the committed schema — nothing to apply.
    NoOp(SchemaDef),
    Apply {
        schema: SchemaDef,
        previous: Option<SchemaDef>,
        rerun: std::collections::BTreeSet<String>,
    },
}

async fn prepare_push(
    pool: &PgPool,
    db: &str,
    schema: SchemaDef,
) -> Result<PreparedPush, RtDbError> {
    // The stored schema is read back from jsonb, so compare in that form.
    let mut schema = as_stored(&schema)?;
    schema.validate()?;
    validate_db_name(db)?;
    validate_search_languages(pool, &schema).await?;

    if !database_exists(pool, db).await? {
        return Err(RtDbError::not_found("unknown database"));
    }

    let previous = load_schema(pool, db).await?;
    // FM-30: grandfather `trgm` on a search index that already existed
    // before this push declared it, so a deployment never silently loses
    // substring search on a routine additive push. Runs before
    // `detect_destructive_changes` (which deliberately does not compare
    // `trgm`, a create-time-only flag) so old and new agree on it, and
    // before persisting `schema` below, so the grandfather is durable.
    par_rt_db_core::engine::grandfather_trgm(previous.as_ref(), &mut schema);
    if let Some(old_schema) = &previous {
        detect_destructive_changes(old_schema, &schema)?;
    }
    reject_unfit_index_where(previous.as_ref(), &schema)?;
    reject_unfit_authorize(db, previous.as_ref(), &schema)?;
    let repaired = match &previous {
        Some(old) => number_in_int64_ttl_tables(pool, &pg_schema(db), old, &schema).await?,
        None => Vec::new(),
    };
    if previous.as_ref() == Some(&schema)
        && repaired.is_empty()
        && !has_trgm_search_index(&schema)
        && stale_not_null_columns(pool, &pg_schema(db), &schema)
            .await?
            .is_empty()
    {
        tracing::info!(
            db,
            "schema push short-circuited: tables map matches the committed schema; no DDL issued"
        );
        return Ok(PreparedPush::NoOp(schema));
    }
    let mut rerun = backfill_affected_tables(previous.as_ref(), &schema);
    rerun.extend(repaired);
    rerun.extend(changed_tables(previous.as_ref(), &schema));
    Ok(PreparedPush::Apply {
        schema,
        previous,
        rerun,
    })
}

/// The DDL transaction shared by both push entry points — advisory extension
/// lock, additive apply, `meta` upsert — in one committed transaction.
/// A `gate` pins a transaction-scoped cap on lock waits
/// (`schema_gate::DDL_LOCK_TIMEOUT`) and fences the transaction against other
/// replicas' backups; `None` preserves the ungated behavior unchanged. `quiesce_generation` fences the transaction against
/// quiesce; `None` leaves it unfenced.
async fn execute_push(
    pool: &PgPool,
    db: &str,
    schema: SchemaDef,
    previous: Option<SchemaDef>,
    rerun: std::collections::BTreeSet<String>,
    gate: Option<&crate::schema_gate::SchemaGate>,
    quiesce_generation: Option<i64>,
) -> Result<(SchemaDef, std::collections::BTreeSet<String>), RtDbError> {
    let mut tx = pool.begin().await?;
    // Const-derived literal, never client input. The `s` suffix is
    // required: a bare number is milliseconds in Postgres time GUCs.
    let set_lock_timeout = gate.map(|_| crate::schema_gate::set_local_lock_timeout_sql());
    if let Some(sql) = &set_lock_timeout {
        sqlx::query(AssertSqlSafe(sql.as_str()))
            .execute(&mut *tx)
            .await?;
    }

    if let Some(gate) = gate {
        gate.fence_ddl(&mut tx).await?;
    }

    // Lock order: EXTENSION_LOCK_KEY, then the quiesce key. Database create
    // takes EXTENSION then BOOTSTRAP and drop takes BOOTSTRAP then the quiesce
    // key, so the reverse order here closes a cycle.
    ensure_extensions(&mut tx).await?;
    if let Some(generation) = quiesce_generation {
        crate::txn::lock_quiesce_fenced(&mut tx, db, generation, true).await?;
        // The fence leaves `lock_timeout` at its default.
        if let Some(sql) = &set_lock_timeout {
            sqlx::query(AssertSqlSafe(sql.as_str()))
                .execute(&mut *tx)
                .await?;
        }
    }

    // Covers databases created before pgvector shipped: ensure the extension is
    // present the first time a vector-index schema is pushed. No-op if already
    // installed (Task 1 installs it at database creation). Serialized by
    // EXTENSION_LOCK_KEY: concurrent IF NOT EXISTS inserts race on
    // pg_extension_name_index (see db.rs).
    sqlx::query("CREATE EXTENSION IF NOT EXISTS vector")
        .execute(&mut *tx)
        .await?;
    // Same for pg_trgm (FM-30 trigram search): installed at database creation
    // since 2026-08-15, backfilled here for older databases.
    sqlx::query("CREATE EXTENSION IF NOT EXISTS pg_trgm")
        .execute(&mut *tx)
        .await?;

    apply_push_ddl(&mut tx, db, previous.as_ref(), &schema).await?;

    tx.commit().await?;
    Ok((schema, rerun))
}

/// A field that becomes required on an existing table (newly added, or
/// optional before) must already be carried by every row, otherwise those rows
/// fail validation on every later write and snapshot import. Shared by push and
/// restore; runs after the apply so the computed and TTL backfills count; the
/// error rolls the whole transaction back.
async fn reject_unbackfilled_required_fields(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    previous: Option<&SchemaDef>,
    schema: &SchemaDef,
) -> Result<(), RtDbError> {
    for (table_name, new_table) in &schema.tables {
        let Some(old_table) = previous.and_then(|s| s.tables.get(table_name)) else {
            continue;
        };
        let table_ident = pg_table(table_name);
        for (field_name, ty) in &new_table.fields {
            // Push rejects optional -> required earlier as a type change; only a
            // restore reaches here with one.
            let was_required = old_table
                .fields
                .get(field_name)
                .is_some_and(|old| !matches!(old, FieldType::Optional { .. }));
            if was_required || matches!(ty, FieldType::Optional { .. }) {
                continue;
            }
            let missing: bool = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT EXISTS(SELECT 1 FROM \"{pg_schema_name}\".\"{table_ident}\" \
                 WHERE NOT (doc ? $1))"
            )))
            .bind(field_name)
            .fetch_one(&mut **tx)
            .await?;
            if missing {
                return Err(RtDbError::schema(format!(
                    "cannot add required field '{table_name}.{field_name}': existing rows lack it; \
                     declare it optional, then backfill with a migrate setDefault, \
                     or for a ttl field declare ttl.defaultDurationMs in the same push"
                )));
            }
        }
    }
    Ok(())
}

/// `rtdb.webhooks` is bootstrapped separately and best-effort at boot; touching
/// a missing relation would abort the caller's whole DDL transaction.
async fn webhooks_table_exists(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<bool, RtDbError> {
    Ok(
        sqlx::query_scalar("SELECT to_regclass('rtdb.webhooks') IS NOT NULL")
            .fetch_one(&mut **tx)
            .await?,
    )
}

/// Moves `db`'s webhook table filters along with a table rename.
pub(crate) async fn rename_webhook_table(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    db: &str,
    from: &str,
    to: &str,
) -> Result<(), RtDbError> {
    if !webhooks_table_exists(tx).await? {
        return Ok(());
    }
    sqlx::query("UPDATE rtdb.webhooks SET tbl = $3 WHERE db = $1 AND tbl = $2")
        .bind(db)
        .bind(from)
        .bind(to)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// Disables (never deletes: a delete cascades to the delivery history) the
/// webhooks filtered on a dropped table, so a later table reusing the name does
/// not inherit them.
pub(crate) async fn disable_webhooks_for_table(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    db: &str,
    table: &str,
) -> Result<(), RtDbError> {
    if !webhooks_table_exists(tx).await? {
        return Ok(());
    }
    let res = sqlx::query(
        "UPDATE rtdb.webhooks SET enabled = false WHERE db = $1 AND tbl = $2 AND enabled",
    )
    .bind(db)
    .bind(table)
    .execute(&mut **tx)
    .await?;
    if res.rows_affected() > 0 {
        tracing::warn!(
            db,
            table,
            webhooks = res.rows_affected(),
            "disabled webhooks filtered on a dropped table"
        );
    }
    Ok(())
}

/// Disables webhooks whose table filter names none of `tables`.
async fn disable_unresolved_webhooks(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    db: &str,
    tables: &[String],
) -> Result<(), RtDbError> {
    if !webhooks_table_exists(tx).await? {
        return Ok(());
    }
    let res = sqlx::query(
        "UPDATE rtdb.webhooks SET enabled = false \
         WHERE db = $1 AND enabled AND tbl IS NOT NULL AND NOT (tbl = ANY($2))",
    )
    .bind(db)
    .bind(tables)
    .execute(&mut **tx)
    .await?;
    if res.rows_affected() > 0 {
        tracing::warn!(
            db,
            webhooks = res.rows_affected(),
            "disabled webhooks whose table filter names no table"
        );
    }
    Ok(())
}

/// Holds EXTENSION_LOCK_KEY for the rest of the transaction: concurrent
/// `IF NOT EXISTS` inserts race on `pg_extension_name_index`.
async fn ensure_extensions(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<(), RtDbError> {
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(crate::db::EXTENSION_LOCK_KEY)
        .execute(&mut **tx)
        .await?;
    // Both are installed at database creation; this backfills databases
    // created before pgvector (vector indexes) and pg_trgm (FM-30) shipped.
    sqlx::query("CREATE EXTENSION IF NOT EXISTS vector")
        .execute(&mut **tx)
        .await?;
    sqlx::query("CREATE EXTENSION IF NOT EXISTS pg_trgm")
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// The additive DDL and `meta` upsert of a push, on the caller's transaction.
async fn apply_push_ddl(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    db: &str,
    previous: Option<&SchemaDef>,
    schema: &SchemaDef,
) -> Result<(), RtDbError> {
    let pg_schema_name = pg_schema(db);
    if let Some(previous) = previous {
        sync_index_names(tx, &pg_schema_name, previous, schema).await?;
        drop_stale_not_null(tx, &pg_schema_name, previous).await?;
        repair_int64_ttl_values(tx, &pg_schema_name, previous, schema).await?;
        reject_unfit_new_fields(tx, &pg_schema_name, previous, schema).await?;
    }
    apply_schema_additive(tx, &pg_schema_name, previous, schema).await?;
    reject_unbackfilled_required_fields(tx, &pg_schema_name, previous, schema).await?;
    let table_names: Vec<String> = schema.tables.keys().cloned().collect();
    disable_unresolved_webhooks(tx, db, &table_names).await?;

    let schema_json = serde_json::to_value(schema).map_err(|err| {
        tracing::error!(error = %err, db, "failed to serialize schema for storage");
        RtDbError::internal("failed to store schema")
    })?;
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO \"{pg_schema_name}\".meta (key, value) VALUES ('schema', $1) \
         ON CONFLICT (key) DO UPDATE SET value = excluded.value"
    )))
    .bind(schema_json)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Snapshot import's push, planned before the body arrives and applied by
/// [`ImportPush::apply`] after it, so no table is locked while a client streams.
pub(crate) struct ImportPush {
    /// The schema the import arrives at.
    pub schema: SchemaDef,
    /// The stored schema the plan was made against.
    pub previous: Option<SchemaDef>,
    apply: bool,
}

impl ImportPush {
    /// Applies the DDL on the import's transaction, under the gate's permit and
    /// a transaction-scoped `lock_timeout`.
    pub(crate) async fn apply(
        &self,
        tx: &mut sqlx::Transaction<'static, sqlx::Postgres>,
        db: &str,
        gate: Option<&crate::schema_gate::SchemaGate>,
    ) -> Result<(), RtDbError> {
        if !self.apply {
            return Ok(());
        }
        let _ddl_permit = match gate {
            Some(gate) => Some(gate.begin_ddl().await?),
            None => None,
        };
        if let Some(gate) = gate {
            gate.fence_ddl(tx).await?;
        }
        sqlx::query(AssertSqlSafe(
            crate::schema_gate::set_local_lock_timeout_sql(),
        ))
        .execute(&mut **tx)
        .await?;
        apply_push_ddl(tx, db, self.previous.as_ref(), &self.schema).await?;
        sqlx::query("SET LOCAL lock_timeout = DEFAULT")
            .execute(&mut **tx)
            .await?;
        Ok(())
    }
}

/// Plans an import's push. The extensions commit on their own, because holding
/// EXTENSION_LOCK_KEY while a client streams the body would stall every push
/// and database create. A gate that refuses DDL now refuses before the body.
pub(crate) async fn prepare_import_push(
    pool: &PgPool,
    db: &str,
    schema: SchemaDef,
    gate: Option<&crate::schema_gate::SchemaGate>,
) -> Result<ImportPush, RtDbError> {
    let (schema, previous) = match prepare_push(pool, db, schema).await? {
        PreparedPush::NoOp(schema) => {
            return Ok(ImportPush {
                previous: Some(schema.clone()),
                schema,
                apply: false,
            });
        }
        PreparedPush::Apply {
            schema, previous, ..
        } => (schema, previous),
    };
    if let Some(gate) = gate {
        drop(gate.begin_ddl().await?);
    }
    let mut tx = pool.begin().await?;
    if let Some(gate) = gate {
        gate.fence_ddl(&mut tx).await?;
    }
    ensure_extensions(&mut tx).await?;
    tx.commit().await?;
    Ok(ImportPush {
        schema,
        previous,
        apply: true,
    })
}

/// Validates `schema`, diffs it against whatever is currently pushed for `db`
/// (rejecting destructive changes), and applies the additive DDL — new tables,
/// new indexed-field columns with backfill, and new indexes — plus the `meta`
/// upsert, all inside a single transaction. A push whose tables map already
/// matches the committed schema applies nothing and returns immediately (see
/// `PreparedPush`). Returns the applied schema plus
/// the set of tables whose live queries must re-run (backfilled rows or a
/// changed declaration) — a subscription otherwise keeps serving stale values,
/// or the old row rule, until the table's next write.
pub async fn push_schema(
    pool: &PgPool,
    db: &str,
    schema: SchemaDef,
) -> Result<(SchemaDef, std::collections::BTreeSet<String>), RtDbError> {
    match prepare_push(pool, db, schema).await? {
        PreparedPush::NoOp(schema) => Ok((schema, std::collections::BTreeSet::new())),
        PreparedPush::Apply {
            schema,
            previous,
            rerun,
        } => execute_push(pool, db, schema, previous, rerun, None, None).await,
    }
}

/// The committer's gated push: identical semantics to [`push_schema`], plus
/// the 2026-11-05 incident bounds — the DDL pass (when one is needed at all)
/// is admitted through the schema gate's concurrency cap, defers while a
/// backup is in flight (a no-op push skips the gate entirely and succeeds
/// during a backup), and runs under a transaction-scoped `lock_timeout` so a
/// stuck table lock surfaces as an error instead of holding a pool
/// connection. Returns whether DDL actually executed.
///
/// Quiesce: a push with anything to apply answers `READ_ONLY` on a quiesced
/// database; one with nothing to apply succeeds.
pub(crate) async fn push_schema_gated(
    pool: &PgPool,
    db: &str,
    schema: SchemaDef,
    gate: &crate::schema_gate::SchemaGate,
) -> Result<PushOutcome, RtDbError> {
    // Read before `prepare_push` so the generation covers the schema it diffs.
    let (quiesced, generation) = crate::db::quiesce_admission(pool, db).await?;
    match prepare_push(pool, db, schema).await? {
        PreparedPush::NoOp(schema) => Ok(PushOutcome {
            schema,
            rerun: std::collections::BTreeSet::new(),
            ddl_executed: false,
        }),
        PreparedPush::Apply {
            schema,
            previous,
            rerun,
        } => {
            if quiesced {
                return Err(RtDbError::read_only());
            }
            let _ddl_permit = gate.begin_ddl().await?;
            let (schema, rerun) = execute_push(
                pool,
                db,
                schema,
                previous,
                rerun,
                Some(gate),
                Some(generation),
            )
            .await?;
            Ok(PushOutcome {
                schema,
                rerun,
                ddl_executed: true,
            })
        }
    }
}

/// Whether any index is a search index with the FM-30 `trgm` flag. A re-push
/// of an otherwise-unchanged schema with such indexes still runs the DDL
/// pass: `create_indexes` re-issues `CREATE INDEX IF NOT EXISTS` for every
/// trgm search index, which is the documented self-heal for a physically
/// dropped trigram GIN (search_test::
/// `trgm_gin_index_created_backfilled_and_idempotent`). Schemas without one
/// — the overwhelming case — short-circuit a no-op re-push with no DDL,
/// unless a column still needs `drop_stale_not_null`.
fn has_trgm_search_index(schema: &SchemaDef) -> bool {
    schema
        .tables
        .values()
        .flat_map(|table| table.indexes.iter())
        .any(|index| index.search && index.trgm)
}

/// Tables whose existing documents a push rewrites, derived from the same
/// conditions the two backfill UPDATEs run under: a computed entry ADDED or
/// CHANGED (removal backfills nothing — stored values stay), and a ttl
/// `defaultDurationMs` newly declared or changed (pre-declaration rows lack
/// the field; the UPDATE's `IS NULL` guard makes a routine re-push a no-op,
/// so unchanged declarations affect nothing). A brand-new table has no rows,
/// so it can never be backfill-affected.
pub(crate) fn backfill_affected_tables(
    previous: Option<&SchemaDef>,
    schema: &SchemaDef,
) -> std::collections::BTreeSet<String> {
    let mut out = std::collections::BTreeSet::new();
    for (name, new_table) in &schema.tables {
        let Some(old_table) = previous.and_then(|s| s.tables.get(name)) else {
            continue;
        };
        let computed_changed = new_table
            .computed
            .iter()
            .any(|(f, e)| old_table.computed.get(f) != Some(e));
        let new_ttl_default = new_table.ttl.as_ref().and_then(|t| t.default_duration_ms);
        let ttl_new = new_ttl_default.is_some()
            && old_table.ttl.as_ref().and_then(|t| t.default_duration_ms) != new_ttl_default;
        if computed_changed || ttl_new {
            out.insert(name.clone());
        }
    }
    out
}

/// Tables present in both schemas whose declaration differs. A changed
/// `ownerField`, `collaboratorsField` or `authorize` rewrites no row, yet
/// changes what every open query on the table may see.
fn changed_tables<'a>(
    previous: Option<&'a SchemaDef>,
    schema: &'a SchemaDef,
) -> impl Iterator<Item = String> + 'a {
    schema.tables.iter().filter_map(move |(name, table)| {
        let old = previous?.tables.get(name)?;
        (old != table).then(|| name.clone())
    })
}

/// Column DDL for a brand-new table: fixed columns (`id`, `doc`, `created_at`,
/// `version`), one typed column per indexed field, plus `deleted_at` when the
/// table declares soft delete. Returns the single `CREATE TABLE` statement in
/// a `Vec` so the caller executes it the same way it executes every other
/// generated statement.
fn create_table_ddl(
    pg_schema_name: &str,
    table_name: &str,
    table: &TableDef,
) -> Result<Vec<String>, RtDbError> {
    let table_ident = pg_table(table_name);
    let indexed = indexed_fields(table);
    let mut columns = vec![
        "\"id\" text PRIMARY KEY".to_string(),
        "\"doc\" jsonb NOT NULL".to_string(),
        "\"created_at\" bigint NOT NULL".to_string(),
        "\"version\" bigint NOT NULL DEFAULT 1".to_string(),
    ];
    for field_name in &indexed {
        let ty = field_type(table, field_name)?;
        let (pg_type, nullable) = indexed_column_type(ty)?;
        let col = pg_col(field_name);
        let not_null = if nullable { "" } else { " NOT NULL" };
        columns.push(format!("\"{col}\" {pg_type}{not_null}"));
    }
    // FM-33 soft delete: the stamp column exists on every soft-delete table
    // from creation (nullable — NULL = live row).
    if table.soft_delete {
        columns.push("\"deleted_at\" timestamptz".to_string());
    }
    Ok(vec![format!(
        "CREATE TABLE \"{pg_schema_name}\".\"{table_ident}\" ({})",
        columns.join(", ")
    )])
}

/// `ALTER TABLE ADD COLUMN IF NOT EXISTS` + backfill for indexed fields
/// present in `new` but absent from `old`. No-op when `old` is `None` — a
/// brand-new table's columns are created by `create_table_ddl` instead. Every
/// row is written: a column left behind by a dropped index may hold old values.
async fn add_missing_columns(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    table_name: &str,
    old: Option<&TableDef>,
    new: &TableDef,
) -> Result<(), RtDbError> {
    let Some(old_table) = old else {
        return Ok(());
    };
    let table_ident = pg_table(table_name);
    let old_indexed = indexed_fields(old_table);
    let new_indexed = indexed_fields(new);
    for field_name in new_indexed.difference(&old_indexed) {
        let ty = field_type(new, field_name)?;
        let (pg_type, _nullable) = indexed_column_type(ty)?;
        let col = pg_col(field_name);

        sqlx::query(AssertSqlSafe(format!(
            "ALTER TABLE \"{pg_schema_name}\".\"{table_ident}\" ADD COLUMN IF NOT EXISTS \"{col}\" {pg_type}"
        )))
        .execute(&mut **tx)
        .await?;

        let expr = backfill_expr(pg_type, field_name)?;
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE \"{pg_schema_name}\".\"{table_ident}\" SET \"{col}\" = {expr}"
        )))
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

/// FM-33: adds the `deleted_at` stamp column to an EXISTING table when
/// `softDelete` is newly declared (`ADD COLUMN IF NOT EXISTS`, same additive
/// pattern as the typed columns in `add_missing_columns`). All existing rows
/// have `deleted_at = NULL` — live — by construction. No-op for a brand-new
/// table (its column is already part of `create_table_ddl`) or when soft
/// delete was already declared.
async fn ensure_soft_delete_column(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    table_name: &str,
    old: Option<&TableDef>,
    new: &TableDef,
) -> Result<(), RtDbError> {
    let Some(old_table) = old else {
        return Ok(());
    };
    if new.soft_delete && !old_table.soft_delete {
        let table_ident = pg_table(table_name);
        sqlx::query(AssertSqlSafe(format!(
            "ALTER TABLE \"{pg_schema_name}\".\"{table_ident}\" \
             ADD COLUMN IF NOT EXISTS \"deleted_at\" timestamptz"
        )))
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

/// Computed-field backfill (ENH-028): when this apply ADDED or CHANGED an
/// entry in the table's computed map, re-derive that field for every existing
/// row (plus its typed column, which `add_missing_columns` may just have
/// added — the doc key it backfills from is absent until the stamp runs).
/// Must run before index creation so a new index builds over final values.
/// No-op for a brand-new table (nothing to backfill yet) or an unchanged map
/// (docs and `version` stay untouched on a pure re-push). This is the one
/// additive-apply site shared by push (`push_schema`) and restore
/// (`reconcile_schema_destructive` from `handle_restore_schema`), so both
/// paths backfill. Removing an entry backfills nothing: stored values stay
/// and become ordinary client-writable fields.
async fn backfill_computed(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    table_name: &str,
    schema: &SchemaDef,
    old: Option<&TableDef>,
    new: &TableDef,
) -> Result<(), RtDbError> {
    let Some(old_table) = old else {
        return Ok(());
    };
    let changed_computed: Vec<String> = new
        .computed
        .iter()
        .filter(|(f, e)| old_table.computed.get(*f) != Some(*e))
        .map(|(f, _)| f.clone())
        .collect();
    if !changed_computed.is_empty() {
        crate::migrate::backfill_computed(
            tx,
            pg_schema_name,
            table_name,
            schema,
            &changed_computed,
        )
        .await?;
    }
    Ok(())
}

/// Creates every index in `new.indexes` that is missing from `old` (or, for a
/// unique index on a table that just gained `softDelete`, rebuilds it — see
/// `rebuild_for_soft_delete` below). Covers search indexes (generated
/// `tsvector` column + trigram GIN + text-search GIN), vector indexes (a
/// write-maintained `vector(N)` column + HNSW), and plain btree/unique
/// indexes (with the soft-delete partial predicate and the duplicate-key
/// pre-check).
async fn create_indexes(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    table_name: &str,
    old: Option<&TableDef>,
    new: &TableDef,
) -> Result<(), RtDbError> {
    let table_ident = pg_table(table_name);
    let old_index_names: HashSet<&str> = old
        .map(|t| t.indexes.iter().map(|index| index.name.as_str()).collect())
        .unwrap_or_default();
    for index in &new.indexes {
        // Trigram GIN over a search index's text `f_` columns (FM-30),
        // gated by the index's `trgm` flag: created for NEW and EXISTING
        // trgm-opted-in search indexes alike — `IF NOT EXISTS` makes
        // re-pushes a no-op and backfills an index whose `trgm` flag was
        // just grandfathered `true` by `push_schema` (the backing `f_`
        // columns exist by this point either way). Accelerates `search`
        // mode `trgm` ILIKE; the query is rejected at the `search`
        // terminal (not seq-scanned) when `trgm` is false — see
        // `query/search.rs::compile_search`.
        if index.search && index.trgm {
            let trgm_ident = pg_index_name("tg", table_name, &index.name);
            let trgm_cols = index
                .fields
                .iter()
                .map(|field_name| format!("\"{}\" gin_trgm_ops", pg_col(field_name)))
                .collect::<Vec<_>>()
                .join(", ");
            sqlx::query(AssertSqlSafe(format!(
                "CREATE INDEX IF NOT EXISTS \"{trgm_ident}\" ON \"{pg_schema_name}\".\"{table_ident}\" \
                 USING GIN ({trgm_cols})"
            )))
            .execute(&mut **tx)
            .await?;
        }
        // FM-33: adding `softDelete` to an existing table widens every
        // unique index's partial predicate (`AND "deleted_at" IS NULL`, see
        // the where_sql composition below). The declared-schema diff sees
        // no index change (fields/where declared identically), so the
        // existing-index skip below would silently keep the narrow
        // predicate — bypass it and physically rebuild the unique ones.
        let soft_delete_newly_added = new.soft_delete && !old.is_some_and(|t| t.soft_delete);
        let rebuild_for_soft_delete =
            soft_delete_newly_added && index.unique && !index.search && index.vector.is_none();
        if old_index_names.contains(index.name.as_str()) && !rebuild_for_soft_delete {
            continue;
        }
        let index_ident = pg_index_name("i", table_name, &index.name);
        if rebuild_for_soft_delete {
            sqlx::query(AssertSqlSafe(format!(
                "DROP INDEX IF EXISTS \"{pg_schema_name}\".\"{index_ident}\""
            )))
            .execute(&mut **tx)
            .await?;
        }
        if index.search {
            // A full-text search index: a generated `tsvector` column over
            // its text fields plus a GIN index on it. The referenced
            // `f_<field>` typed columns are created with the table (new) or
            // added and backfilled just above (existing), so they already
            // exist by this point. `to_tsvector(regconfig, text)` is
            // immutable, so it is allowed in a STORED generated column. The
            // `regconfig` is the index's declared `language` (default
            // `english`); the literal is format-validated in
            // `schema::validate_structure` and existence-checked in
            // `validate_search_languages`, so it is safe to interpolate.
            let sv_col = pg_search_col(&index.name);
            let regconfig = index.language.as_deref().unwrap_or(DEFAULT_SEARCH_LANGUAGE);
            let terms: Vec<String> = index
                .fields
                .iter()
                .map(|field_name| format!("coalesce(\"{}\", '')", pg_col(field_name)))
                .collect();
            sqlx::query(AssertSqlSafe(format!(
                "ALTER TABLE \"{pg_schema_name}\".\"{table_ident}\" \
                 ADD COLUMN \"{sv_col}\" tsvector GENERATED ALWAYS AS \
                 (to_tsvector('{regconfig}'::regconfig, {})) STORED",
                terms.join(" || ' ' || ")
            )))
            .execute(&mut **tx)
            .await?;
            sqlx::query(AssertSqlSafe(format!(
                "CREATE INDEX \"{index_ident}\" ON \"{pg_schema_name}\".\"{table_ident}\" \
                 USING GIN (\"{sv_col}\")"
            )))
            .execute(&mut **tx)
            .await?;
        } else if let Some(vec_spec) = &index.vector {
            // Vector index: a plain `vector(N)` column (write-maintained by
            // Task 5, not generated — pgvector has no jsonb->vector generated
            // cast) plus an HNSW index over the declared metric (cosine/l2/ip,
            // ENH-007). The filterFields' `f_` columns already exist (created
            // with the table / added+backfilled above).
            let v_col = pg_vector_col(&index.name);
            let dim = vec_spec.dimensions;
            let vfield = index
                .fields
                .first()
                .ok_or_else(|| RtDbError::internal("vector index missing its field"))?;
            sqlx::query(AssertSqlSafe(format!(
                "ALTER TABLE \"{pg_schema_name}\".\"{table_ident}\" \
                 ADD COLUMN \"{v_col}\" vector({dim})"
            )))
            .execute(&mut **tx)
            .await?;
            // Backfill from existing rows (no-op on a brand-new table).
            // `vfield` is a doc field name validated by is_valid_identifier
            // in Task 3, and lives in a string literal here, not an identifier.
            sqlx::query(AssertSqlSafe(format!(
                "UPDATE \"{pg_schema_name}\".\"{table_ident}\" \
                 SET \"{v_col}\" = (doc->>'{vfield}')::vector \
                 WHERE doc ? '{vfield}'"
            )))
            .execute(&mut **tx)
            .await?;
            let opclass = vec_spec.metric.opclass();
            sqlx::query(AssertSqlSafe(format!(
                "CREATE INDEX \"{index_ident}\" ON \"{pg_schema_name}\".\"{table_ident}\" \
                 USING hnsw (\"{v_col}\" {opclass})"
            )))
            .execute(&mut **tx)
            .await?;
        } else {
            let cols: Vec<String> = index
                .fields
                .iter()
                .map(|field_name| format!("\"{}\"", pg_col(field_name)))
                .collect();

            // Partial-index predicate (literal SQL — see
            // `compile_filter_literal`). `Option<String>` already carries a
            // leading " WHERE " when present; shadow-bind a `&str` for
            // interpolation (`Option` has no `Display` impl).
            let mut where_sql = match &index.r#where {
                Some(pred) => {
                    let frag = compile_filter_literal(pred, new)?;
                    format!(" WHERE {frag}")
                }
                None => String::new(),
            };
            // FM-33: a unique index on a soft-delete table excludes
            // soft-deleted rows — a stamped row holding a key must never
            // conflict with a fresh insert of the same key. The declared
            // `where` composes (`AND`); a bare unique index gains
            // `WHERE "deleted_at" IS NULL`. `render_filter_literal_node`
            // parenthesizes every And/Or node, so appending is
            // precedence-safe. Non-unique indexes are untouched (their
            // `where` is scan shaping, not correctness).
            if index.unique && new.soft_delete {
                if where_sql.is_empty() {
                    where_sql = " WHERE \"deleted_at\" IS NULL".to_string();
                } else {
                    where_sql.push_str(" AND \"deleted_at\" IS NULL");
                }
            }
            let where_sql = where_sql.as_str();

            // Pre-check for a clear CONFLICT before CREATE UNIQUE INDEX (the
            // CREATE itself remains the authoritative, race-free guarantee).
            if index.unique {
                let grouped = cols.join(", ");
                // The index treats NULLs as distinct, GROUP BY does not.
                let present = cols
                    .iter()
                    .map(|col| format!("{col} IS NOT NULL"))
                    .collect::<Vec<_>>()
                    .join(" AND ");
                let joiner = if where_sql.is_empty() {
                    " WHERE "
                } else {
                    " AND "
                };
                let sql = format!(
                    "SELECT {grouped} FROM \"{pg_schema_name}\".\"{table_ident}\"{where_sql}{joiner}{present} \
                     GROUP BY {grouped} HAVING count(*) > 1 LIMIT 5"
                );
                match sqlx::query(AssertSqlSafe(sql)).fetch_all(&mut **tx).await {
                    Ok(rows) if !rows.is_empty() => {
                        return Err(RtDbError::conflict(format!(
                            "unique index '{}' cannot be created: {} existing row(s) duplicate its key",
                            index.name,
                            rows.len()
                        )));
                    }
                    // A pre-check fetch error is unexpected (cols is
                    // non-empty and the table exists in the tx); warn and
                    // fall through — CREATE UNIQUE INDEX remains the
                    // authoritative, race-free check either way.
                    Err(e) => tracing::warn!(
                        error = %e,
                        "unique-index dup pre-check failed; deferring to CREATE UNIQUE INDEX",
                    ),
                    Ok(_) => {}
                }
            }

            let unique_kw = if index.unique { "UNIQUE " } else { "" };
            // A UNIQUE index covers exactly its declared fields — appending a
            // per-row-distinct column like `created_at` would make every key
            // distinct and silently defeat the uniqueness guarantee. Non-
            // unique btree indexes keep the trailing `created_at` tiebreaker
            // so take/first/paginate scans get a deterministic physical order.
            let index_cols = if index.unique {
                cols.join(", ")
            } else {
                format!("{}, \"created_at\"", cols.join(", "))
            };
            sqlx::query(AssertSqlSafe(format!(
                "CREATE {unique_kw}INDEX \"{index_ident}\" ON \"{pg_schema_name}\".\"{table_ident}\" ({index_cols}){where_sql}"
            )))
            .execute(&mut **tx)
            .await
            .map_err(|e| RtDbError::from_create_index(e, &index.name))?;
        }
    }
    Ok(())
}

fn is_int64(ty: Option<&FieldType>) -> bool {
    matches!(ty, Some(FieldType::Int64))
}

/// `(table, ttl field)` of every surviving int64 ttl field, the ones an earlier
/// release's ttl default could have filled with a JSON number.
fn int64_ttl_fields<'a>(
    previous: &'a SchemaDef,
    schema: &'a SchemaDef,
) -> impl Iterator<Item = (&'a str, &'a str)> {
    schema.tables.iter().filter_map(|(name, table)| {
        let field = &table.ttl.as_ref()?.field;
        let old = previous.tables.get(name)?;
        (is_int64(table.fields.get(field)) && is_int64(old.fields.get(field)))
            .then_some((name.as_str(), field.as_str()))
    })
}

/// Tables holding a JSON number in an int64 ttl field.
async fn number_in_int64_ttl_tables(
    pool: &PgPool,
    pg_schema_name: &str,
    previous: &SchemaDef,
    schema: &SchemaDef,
) -> Result<Vec<String>, RtDbError> {
    let mut tables = Vec::new();
    for (table_name, field) in int64_ttl_fields(previous, schema) {
        let table_ident = pg_table(table_name);
        let held: bool = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT EXISTS(SELECT 1 FROM \"{pg_schema_name}\".\"{table_ident}\" \
             WHERE jsonb_typeof(doc->$1::text) = 'number')"
        )))
        .bind(field)
        .fetch_one(pool)
        .await?;
        if held {
            tables.push(table_name.to_string());
        }
    }
    Ok(tables)
}

/// Turns those numbers into their decimal text. The typed column is already
/// right, and `version` stays.
async fn repair_int64_ttl_values(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    previous: &SchemaDef,
    schema: &SchemaDef,
) -> Result<(), RtDbError> {
    for (table_name, field) in int64_ttl_fields(previous, schema) {
        let table_ident = pg_table(table_name);
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE \"{pg_schema_name}\".\"{table_ident}\" \
             SET doc = jsonb_set(doc, ARRAY[$1::text], to_jsonb(doc->>$1::text)) \
             WHERE jsonb_typeof(doc->$1::text) = 'number'"
        )))
        .bind(field)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

/// A field declared on an existing table can already hold values: a restore
/// that removed it kept them in `doc`. They must fit the declared type.
async fn reject_unfit_new_fields(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    previous: &SchemaDef,
    schema: &SchemaDef,
) -> Result<(), RtDbError> {
    for (table_name, table) in &schema.tables {
        let Some(old) = previous.tables.get(table_name) else {
            continue;
        };
        let added: Vec<&str> = table
            .fields
            .keys()
            .filter(|field| !old.fields.contains_key(*field))
            .map(String::as_str)
            .collect();
        if added.is_empty() {
            continue;
        }
        let table_ident = pg_table(table_name);
        let held: bool = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT EXISTS(SELECT 1 FROM \"{pg_schema_name}\".\"{table_ident}\" \
             WHERE doc ?| $1)"
        )))
        .bind(&added)
        .fetch_one(&mut **tx)
        .await?;
        if !held {
            continue;
        }
        let indexed = indexed_fields(table);
        for (field, ty) in &table.fields {
            // An unindexed computed value is re-stamped before anything reads it.
            let restamped = table.computed.contains_key(field) && !indexed.contains(field);
            if added.contains(&field.as_str()) && !restamped {
                reject_unfit_rows(tx, pg_schema_name, table_name, field, ty, Unfit::Push).await?;
            }
        }
    }
    Ok(())
}

/// Backfills the TTL field on existing rows when a `default_duration_ms` is
/// declared: stamps `f_<field> = created_at + default` for rows that lack the
/// field. Runs for both new and existing tables (no NULL rows ⇒ no-op) and
/// preserves any caller-set value via the `IS NULL` guard. The typed column
/// is updated alongside the jsonb `doc` because reads (merge_doc) return the
/// doc, not the column — updating only the column would make the backfill
/// invisible to queries. Identifiers are validated/lowercased via `pg_*`;
/// only the duration is bound, never interpolated. The field name baked into
/// `jsonb_build_object` is a validated identifier (same literal-interpolation
/// pattern as `backfill_expr` above).
async fn backfill_ttl_default(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    table_name: &str,
    new: &TableDef,
) -> Result<Vec<String>, RtDbError> {
    let Some(ttl) = &new.ttl else {
        return Ok(Vec::new());
    };
    let Some(d) = ttl.default_duration_ms else {
        return Ok(Vec::new());
    };
    let table_ident = pg_table(table_name);
    let col = pg_col(&ttl.field);
    let field = &ttl.field;
    // Saturates like the insert-time stamp.
    let expiry = "LEAST(created_at::numeric + $1, 9223372036854775807)::bigint";
    // int64 travels as a decimal string.
    let cast = if is_int64(new.fields.get(field)) {
        "::text"
    } else {
        ""
    };
    let filled = sqlx::query_scalar(AssertSqlSafe(format!(
        "UPDATE \"{pg_schema_name}\".\"{table_ident}\" \
         SET \"{col}\" = {expiry}, \
             doc = doc || jsonb_build_object('{field}', ({expiry}){cast}) \
         WHERE \"{col}\" IS NULL RETURNING id"
    )))
    .bind(d)
    .fetch_all(&mut **tx)
    .await?;
    Ok(filled)
}

/// Reads hide soft-deleted rows only while the schema declares `softDelete`,
/// so dropping the declaration over a stamped row would bring it back. Runs for
/// push, import and restore alike.
async fn reject_revealing_deleted_rows(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    table_name: &str,
    old: &TableDef,
    new: &TableDef,
) -> Result<(), RtDbError> {
    if !old.soft_delete || new.soft_delete {
        return Ok(());
    }
    let table_ident = pg_table(table_name);
    let held: bool = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT EXISTS(SELECT 1 FROM \"{pg_schema_name}\".\"{table_ident}\" \
         WHERE \"deleted_at\" IS NOT NULL)"
    )))
    .fetch_one(&mut **tx)
    .await?;
    if held {
        return Err(RtDbError::schema(format!(
            "cannot remove softDelete from table '{table_name}': it holds deleted rows, which \
             would become visible again; undelete them, or let the ttl reaper remove them"
        )));
    }
    Ok(())
}

/// Additive table + index DDL shared by `push_schema` and the destructive
/// reconcile. `previous` is the currently-applied schema (`None` = fresh); only
/// NEW tables/columns/indexes (in `schema` but not `previous`) are created.
/// Runs inside the caller's transaction. No `meta` upsert — the caller owns
/// that. Orchestrates the per-table create/alter, computed backfill, sequence,
/// TTL-backfill, and index steps in the order the table must see them: columns
/// first, then the TTL backfill, then the computed backfill (a computed expr
/// may read a just-added column or the ttl field, as on an insert), and both
/// backfills before indexes (a new index builds over final values).
async fn apply_schema_additive(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    previous: Option<&SchemaDef>,
    schema: &SchemaDef,
) -> Result<(), RtDbError> {
    for (table_name, new_table) in &schema.tables {
        let old_table = previous.and_then(|s| s.tables.get(table_name));

        match old_table {
            None => {
                free_table_name(tx, pg_schema_name, table_name).await?;
                for stmt in create_table_ddl(pg_schema_name, table_name, new_table)? {
                    sqlx::query(AssertSqlSafe(stmt)).execute(&mut **tx).await?;
                }
            }
            Some(old) => {
                reject_revealing_deleted_rows(tx, pg_schema_name, table_name, old, new_table)
                    .await?;
                add_missing_columns(tx, pg_schema_name, table_name, old_table, new_table).await?;
                ensure_soft_delete_column(tx, pg_schema_name, table_name, old_table, new_table)
                    .await?;
            }
        }

        let filled = backfill_ttl_default(tx, pg_schema_name, table_name, new_table).await?;
        if let Some(ttl) = &new_table.ttl {
            // Unchanged computed entries over the ttl field are stale too.
            crate::migrate::restamp_computed_reading(
                tx,
                pg_schema_name,
                table_name,
                schema,
                &ttl.field,
                &filled,
            )
            .await?;
        }
        backfill_computed(tx, pg_schema_name, table_name, schema, old_table, new_table).await?;

        // Auto-increment sequence: created (and repositioned past any stored
        // values) whenever the declaration is newly present — new table,
        // declaration added to an existing table, or declaration changed.
        // Unchanged declarations skip this so a routine re-push never
        // disturbs the sequence's position.
        apply_sequence(tx, pg_schema_name, table_name, old_table, new_table).await?;

        create_indexes(tx, pg_schema_name, table_name, old_table, new_table).await?;
    }
    Ok(())
}

/// Pure enumeration of the DDL needed to make `current`'s shape match `target`.
/// The inverse of `detect_destructive_changes`: instead of rejecting the first
/// difference, it lists everything to drop and (via `apply_schema_additive`) add.
pub(crate) struct ReconcileDiff {
    pub drop_tables: Vec<String>,
    /// `(table, index_name)` — drop these indexes (by their physical ident).
    pub drop_indexes: Vec<(String, String)>,
    /// `(table, field_name)` — drop these typed index columns (doc jsonb is preserved).
    pub drop_columns: Vec<(String, String)>,
    /// search indexes to drop also need their generated tsvector column removed.
    pub drop_search_cols: Vec<(String, String)>,
    /// vector indexes to drop also need their write-maintained `vector(N)`
    /// column removed (the `v_<index>` column; the vector field itself is NOT a
    /// typed `f_` column — it lives only in `doc` jsonb and the `v_` column).
    pub drop_vector_cols: Vec<(String, String)>,
    /// tables whose auto-increment sequence must be dropped — the table is
    /// going away, or its `autoIncrementField` declaration is removed/changed.
    /// Sequences are standalone (not OWNED BY a column), so nothing else
    /// cascades to them.
    pub drop_sequences: Vec<String>,
}

/// Whether two declarations describe one physical index. `trgm` is left out:
/// its twin is created or kept on its own.
fn same_index(a: &IndexDef, b: &IndexDef) -> bool {
    let mut b = b.clone();
    b.trgm = a.trgm;
    *a == b
}

pub(crate) fn reconcile_diff(current: &SchemaDef, target: &SchemaDef) -> ReconcileDiff {
    let mut drop_tables = Vec::new();
    let mut drop_indexes = Vec::new();
    let mut drop_columns = Vec::new();
    let mut drop_search_cols = Vec::new();
    let mut drop_vector_cols = Vec::new();
    let mut drop_sequences = Vec::new();

    for (table_name, cur_table) in &current.tables {
        match target.tables.get(table_name) {
            None => {
                drop_tables.push(table_name.clone());
                if cur_table.auto_increment_field.is_some() {
                    drop_sequences.push(table_name.clone());
                }
            }
            Some(tgt_table) => {
                if cur_table.auto_increment_field.as_deref()
                    != tgt_table.auto_increment_field.as_deref()
                {
                    drop_sequences.push(table_name.clone());
                }
                let cur_indexed_set = indexed_fields(cur_table);
                let tgt_indexed_set = indexed_fields(tgt_table);
                let cur_indexed: HashSet<&str> =
                    cur_indexed_set.iter().map(String::as_str).collect();
                let tgt_indexed: HashSet<&str> =
                    tgt_indexed_set.iter().map(String::as_str).collect();
                for field in cur_indexed.difference(&tgt_indexed) {
                    drop_columns.push((table_name.clone(), field.to_string()));
                }
                for idx in &cur_table.indexes {
                    if !tgt_table.indexes.iter().any(|t| same_index(idx, t)) {
                        drop_indexes.push((table_name.clone(), idx.name.clone()));
                        if idx.search {
                            drop_search_cols.push((table_name.clone(), idx.name.clone()));
                        }
                        if idx.vector.is_some() {
                            drop_vector_cols.push((table_name.clone(), idx.name.clone()));
                        }
                    }
                }
            }
        }
    }
    ReconcileDiff {
        drop_tables,
        drop_indexes,
        drop_columns,
        drop_search_cols,
        drop_vector_cols,
        drop_sequences,
    }
}

/// `(table_ident, column)` of every typed column that is `NOT NULL` in the
/// catalog although its field is declared optional, or no index uses it.
async fn stale_not_null_columns<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    pg_schema_name: &str,
    schema: &SchemaDef,
) -> Result<Vec<(String, String)>, RtDbError> {
    let not_null: Vec<(String, String)> = sqlx::query_as(
        "SELECT table_name::text, column_name::text FROM information_schema.columns \
         WHERE table_schema = $1 AND is_nullable = 'NO'",
    )
    .bind(pg_schema_name)
    .fetch_all(executor)
    .await?;
    let not_null: HashSet<(String, String)> = not_null.into_iter().collect();
    let mut stale = Vec::new();
    for (table_name, table) in &schema.tables {
        let table_ident = pg_table(table_name);
        let mut required = HashSet::new();
        for field in indexed_fields(table) {
            if !matches!(field_type(table, &field)?, FieldType::Optional { .. }) {
                required.insert(pg_col(&field));
            }
        }
        stale.extend(
            not_null
                .iter()
                .filter(|(t, c)| *t == table_ident && c.starts_with("f_") && !required.contains(c))
                .cloned(),
        );
    }
    Ok(stale)
}

/// Repairs columns an earlier release left `NOT NULL` when `changeType` made
/// their field optional, or left one behind with a dropped index. `schema` is the one the tables currently implement.
/// Catalog-only: no row is rewritten, and `NOT NULL` is never added.
pub(crate) async fn drop_stale_not_null(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    schema: &SchemaDef,
) -> Result<(), RtDbError> {
    for (table_ident, column) in stale_not_null_columns(&mut **tx, pg_schema_name, schema).await? {
        sqlx::query(AssertSqlSafe(format!(
            "ALTER TABLE \"{pg_schema_name}\".\"{table_ident}\" \
             ALTER COLUMN \"{column}\" DROP NOT NULL"
        )))
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

/// Removes a dropped table from every machine token's allowlist and insert
/// rules. An emptied allowlist means revoked, never unrestricted.
pub(crate) async fn drop_token_table(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    db: &str,
    table: &str,
) -> Result<(), RtDbError> {
    sqlx::query(
        "UPDATE rtdb_auth.machine_tokens \
         SET tables = array_remove(tables, $2), \
             revoked = revoked OR cardinality(array_remove(tables, $2)) = 0, \
             insert_values = NULLIF(insert_values - $2::text, '{}'::jsonb) \
         WHERE db_name = $1 AND $2 = ANY(tables)",
    )
    .bind(db)
    .bind(table)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Rows read per statement by [`reject_unfit_rows`].
const RESTORE_SCAN_CHUNK: i64 = 1_000;

/// Prepares surviving tables whose column types a restore has to change.
/// Stored documents keep whatever a later `changeType` made of them, so every
/// value of a retyped field is checked against the target type, soft-deleted
/// rows included, and one that does not fit refuses the restore. A table with a
/// typed column of the wrong type is added to `diff` with all its indexes, so
/// the additive pass rebuilds them and backfills from the documents. The column
/// type is read from the catalog: an earlier restore could leave it behind the
/// declared one.
async fn plan_column_rebuild(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    current: &SchemaDef,
    target: &SchemaDef,
    diff: &mut ReconcileDiff,
) -> Result<(), RtDbError> {
    let columns: Vec<(String, String, String, String)> = sqlx::query_as(
        "SELECT table_name::text, column_name::text, data_type::text, is_nullable::text \
         FROM information_schema.columns WHERE table_schema = $1",
    )
    .bind(pg_schema_name)
    .fetch_all(&mut **tx)
    .await?;
    for (table_name, table) in &target.tables {
        let Some(old) = current.tables.get(table_name) else {
            continue;
        };
        let physical = pg_table(table_name);
        let mut wrong = Vec::new();
        for field in indexed_fields(table) {
            let (pg_type, nullable) = indexed_column_type(field_type(table, &field)?)?;
            let column = pg_col(&field);
            if columns.iter().any(|(t, c, data_type, is_nullable)| {
                *t == physical
                    && *c == column
                    && (data_type != pg_type || (nullable && is_nullable == "NO"))
            }) {
                wrong.push(field);
            }
        }
        for (field, ty) in &table.fields {
            let rebuilt = wrong.contains(field);
            // A computed entry this restore changes is re-stamped anyway. A
            // rebuilt column is checked even so: it is backfilled first.
            let restamped = table
                .computed
                .get(field)
                .is_some_and(|expr| old.computed.get(field) != Some(expr));
            if rebuilt || (old.fields.get(field) != Some(ty) && !restamped) {
                reject_unfit_rows(tx, pg_schema_name, table_name, field, ty, Unfit::Restore)
                    .await?;
            }
        }
        if wrong.is_empty() {
            continue;
        }
        for index in &old.indexes {
            let entry = (table_name.clone(), index.name.clone());
            if diff.drop_indexes.contains(&entry) {
                continue;
            }
            if index.search {
                diff.drop_search_cols.push(entry.clone());
            }
            if index.vector.is_some() {
                diff.drop_vector_cols.push(entry.clone());
            }
            diff.drop_indexes.push(entry);
        }
        for field in wrong {
            diff.drop_columns.push((table_name.clone(), field));
        }
    }
    Ok(())
}

/// The operation a stored value blocks.
#[derive(Clone, Copy)]
enum Unfit {
    Push,
    Restore,
}

async fn reject_unfit_rows(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pg_schema_name: &str,
    table_name: &str,
    field: &str,
    ty: &FieldType,
    operation: Unfit,
) -> Result<(), RtDbError> {
    let physical = pg_table(table_name);
    let mut after = String::new();
    loop {
        let rows: Vec<(String, serde_json::Value)> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT id, doc->$1::text FROM \"{pg_schema_name}\".\"{physical}\" \
             WHERE id > $2 AND doc ? $1::text ORDER BY id LIMIT $3"
        )))
        .bind(field)
        .bind(&after)
        .bind(RESTORE_SCAN_CHUNK)
        .fetch_all(&mut **tx)
        .await?;
        if let Some((id, _)) = rows.iter().find(|(_, v)| !validate_value(ty, v)) {
            return Err(RtDbError::bad_request(match operation {
                Unfit::Restore => format!(
                    "cannot restore: '{table_name}.{field}' of document {id} does not fit the \
                     restored type; rewrite those values with a migrate, or restore another version"
                ),
                Unfit::Push => format!(
                    "cannot add field '{table_name}.{field}': document {id} still holds a value \
                     that does not fit the declared type; declare the field with its old type \
                     first, then use a migrate changeType or dropField"
                ),
            }));
        }
        let Some((last, _)) = rows.into_iter().next_back() else {
            return Ok(());
        };
        after = last;
    }
}

/// Destructive reconcile: drop tables/columns/indexes in `current` but not
/// `target`, add those in `target` but not `current`, inside the caller's tx.
/// Returns the set of touched table names (for subscription fan-out). Does NOT
/// touch `meta` — the caller upserts the target blob.
///
/// Drop order is indexes → search-generated tsvector columns → vector-index
/// `vector(N)` columns → typed `f_` columns → tables, so each index's
/// generated/maintained column is removed before any backing `f_` column, and
/// indexes always go before any column/table they depend on. Identifiers are
/// produced by the existing validated `pg_*` helpers and `IF EXISTS` guards
/// every drop, so a partial state from a prior failed reconcile is itself
/// reconcilable. Document jsonb is never touched — only the redundant
/// typed/index copies are — so a restore that removes an index column preserves
/// the doc data.
pub async fn reconcile_schema_destructive(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    db: &str,
    current: &SchemaDef,
    target: &SchemaDef,
) -> Result<Vec<String>, RtDbError> {
    let pg_schema_name = pg_schema(db);
    let mut diff = reconcile_diff(current, target);
    let mut touched: HashSet<String> = HashSet::new();

    sync_index_names(tx, &pg_schema_name, current, target).await?;
    drop_stale_not_null(tx, &pg_schema_name, current).await?;
    plan_column_rebuild(tx, &pg_schema_name, current, target, &mut diff).await?;
    // Dropping a column takes every partial index reading it along; dropping
    // those here makes the additive pass build them again.
    for (table_name, field) in &diff.drop_columns {
        if let Some(table) = current.tables.get(table_name) {
            drop_indexes_reading(&mut diff.drop_indexes, table_name, table, field);
        }
    }

    // A partial index over an unindexed field has no column to drop, yet its
    // SQL casts to the field's declared type.
    for (table_name, table) in &current.tables {
        let Some(wanted) = target.tables.get(table_name) else {
            continue;
        };
        let retyped = table
            .fields
            .iter()
            .filter(|(field, ty)| wanted.fields.get(*field).is_some_and(|w| w != *ty));
        for (field, _) in retyped {
            drop_indexes_reading(&mut diff.drop_indexes, table_name, table, field);
        }
    }

    // Standalone sequences (no column dependency), so they can go first.
    for table in &diff.drop_sequences {
        let seq_ident = pg_sequence(table);
        sqlx::query(AssertSqlSafe(format!(
            "DROP SEQUENCE IF EXISTS \"{pg_schema_name}\".\"{seq_ident}\""
        )))
        .execute(&mut **tx)
        .await?;
        touched.insert(table.clone());
    }

    for (table, index_name) in &diff.drop_indexes {
        let index_ident = pg_index_name("i", table, index_name);
        sqlx::query(AssertSqlSafe(format!(
            "DROP INDEX IF EXISTS \"{pg_schema_name}\".\"{index_ident}\""
        )))
        .execute(&mut **tx)
        .await?;
        // A search index also owns a trigram GIN (FM-30) beside its tsvector
        // GIN; btree/vector indexes have no `tg_` twin and the guarded drop is
        // a no-op for them.
        let trgm_ident = pg_index_name("tg", table, index_name);
        sqlx::query(AssertSqlSafe(format!(
            "DROP INDEX IF EXISTS \"{pg_schema_name}\".\"{trgm_ident}\""
        )))
        .execute(&mut **tx)
        .await?;
        touched.insert(table.clone());
    }
    for (table, index_name) in &diff.drop_search_cols {
        let table_ident = pg_table(table);
        let sv_col = pg_search_col(index_name);
        sqlx::query(AssertSqlSafe(format!(
            "ALTER TABLE \"{pg_schema_name}\".\"{table_ident}\" DROP COLUMN IF EXISTS \"{sv_col}\""
        )))
        .execute(&mut **tx)
        .await?;
        touched.insert(table.clone());
    }
    for (table, index_name) in &diff.drop_vector_cols {
        let table_ident = pg_table(table);
        let v_col = pg_vector_col(index_name);
        sqlx::query(AssertSqlSafe(format!(
            "ALTER TABLE \"{pg_schema_name}\".\"{table_ident}\" DROP COLUMN IF EXISTS \"{v_col}\""
        )))
        .execute(&mut **tx)
        .await?;
        touched.insert(table.clone());
    }
    for (table, field) in &diff.drop_columns {
        let table_ident = pg_table(table);
        let col = pg_col(field);
        sqlx::query(AssertSqlSafe(format!(
            "ALTER TABLE \"{pg_schema_name}\".\"{table_ident}\" DROP COLUMN IF EXISTS \"{col}\""
        )))
        .execute(&mut **tx)
        .await?;
        touched.insert(table.clone());
    }
    for table in &diff.drop_tables {
        let table_ident = pg_table(table);
        if let Some(def) = current.tables.get(table) {
            crate::change_log::insert_table_deletes(
                tx,
                &pg_schema_name,
                table,
                def.owner_field.as_deref(),
                def.soft_delete,
            )
            .await?;
        }
        sqlx::query(AssertSqlSafe(format!(
            "DROP TABLE IF EXISTS \"{pg_schema_name}\".\"{table_ident}\""
        )))
        .execute(&mut **tx)
        .await?;
        drop_token_table(tx, db, table).await?;
        disable_webhooks_for_table(tx, db, table).await?;
        touched.insert(table.clone());
    }

    // Additive side: anything in target not in (post-drop) current. An index
    // dropped above for a changed definition must not count as present.
    let mut kept = current.clone();
    for (table, index_name) in &diff.drop_indexes {
        if let Some(def) = kept.tables.get_mut(table) {
            def.indexes.retain(|i| i.name != *index_name);
        }
    }
    apply_schema_additive(tx, &pg_schema_name, Some(&kept), target).await?;
    reject_unbackfilled_required_fields(tx, &pg_schema_name, Some(current), target).await?;
    for table_name in target.tables.keys() {
        touched.insert(table_name.clone());
    }
    Ok(touched.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[tokio::test]
    async fn request_ddl_guard_single_flights_and_isolates_pools() -> anyhow::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let pool = PgPool::connect_lazy("postgres://localhost/unused")?;
        let calls = AtomicUsize::new(0);
        let run = || async {
            calls.fetch_add(1, Ordering::SeqCst);
            tokio::task::yield_now().await;
            Ok(())
        };
        let guard = SideTableGuard::Workflows;
        let (a, b) = tokio::join!(
            ensure_side_table_with(guard, &pool, "guard_test", run()),
            ensure_side_table_with(guard, &pool, "guard_test", run())
        );
        a?;
        b?;
        ensure_side_table_with(guard, &pool.clone(), "guard_test", run()).await?;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        ensure_side_table_with(guard, &pool, "another_db", run()).await?;
        ensure_side_table_with(SideTableGuard::Storage, &pool, "guard_test", run()).await?;
        let other_pool = PgPool::connect_lazy("postgres://localhost/unused")?;
        ensure_side_table_with(guard, &other_pool, "guard_test", run()).await?;
        assert_eq!(calls.load(Ordering::SeqCst), 4);
        pool.close().await;
        other_pool.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn request_ddl_guard_does_not_retain_pool_lifetime() -> anyhow::Result<()> {
        let pool = PgPool::connect_lazy("postgres://localhost/unused")?;
        let weak_options = Arc::downgrade(&pool.connect_options());
        ensure_side_table_with(SideTableGuard::Storage, &pool, "guard_drop", async {
            Ok(())
        })
        .await?;
        drop(pool);
        assert_eq!(
            weak_options.strong_count(),
            0,
            "the registry must not retain the pool or its connections"
        );
        Ok(())
    }

    #[tokio::test]
    async fn request_ddl_guard_retries_failure() -> anyhow::Result<()> {
        let pool = PgPool::connect_lazy("postgres://localhost/unused")?;
        let guard = SideTableGuard::SchemaHistory;
        assert!(
            ensure_side_table_with(guard, &pool, "guard_retry", async {
                Err(RtDbError::internal("test failure"))
            })
            .await
            .is_err()
        );
        ensure_side_table_with(guard, &pool, "guard_retry", async { Ok(()) }).await?;
        ensure_side_table_with(guard, &pool, "guard_retry", async {
            Err(RtDbError::internal("must not run"))
        })
        .await?;
        pool.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn request_ddl_guard_retries_cancelled_initialization() -> anyhow::Result<()> {
        let pool = PgPool::connect_lazy("postgres://localhost/unused")?;
        let guard = SideTableGuard::ChangeLog;
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let task_pool = pool.clone();
        let task = tokio::spawn(async move {
            ensure_side_table_with(guard, &task_pool, "guard_cancel", async {
                let _ = started_tx.send(());
                std::future::pending::<Result<(), RtDbError>>().await
            })
            .await
        });
        started_rx.await?;
        task.abort();
        assert!(task.await.is_err_and(|error| error.is_cancelled()));
        ensure_side_table_with(guard, &pool, "guard_cancel", async { Ok(()) }).await?;
        pool.close().await;
        Ok(())
    }

    fn lit(s: &str) -> FieldType {
        FieldType::Literal {
            value: serde_json::Value::String(s.to_string()),
        }
    }

    fn union_of(vals: &[&str]) -> FieldType {
        FieldType::Union {
            variants: vals.iter().map(|v| lit(v)).collect(),
        }
    }

    fn single_table(
        table: &str,
        fields: BTreeMap<String, FieldType>,
    ) -> BTreeMap<String, TableDef> {
        let mut tables = BTreeMap::new();
        tables.insert(
            table.to_string(),
            TableDef {
                constraints: std::collections::BTreeMap::new(),
                defaults: std::collections::BTreeMap::new(),
                computed: std::collections::BTreeMap::new(),
                fields,
                indexes: vec![],
                owner_field: None,
                collaborators_field: None,
                ttl: None,
                updated_at_field: None,
                auto_increment_field: None,
                authorize: None,

                soft_delete: false,

                ..Default::default()
            },
        );
        tables
    }

    fn one_field_schema(table: &str, field: &str, ty: FieldType) -> SchemaDef {
        let mut fields = BTreeMap::new();
        fields.insert(field.to_string(), ty);
        SchemaDef {
            tables: single_table(table, fields),
        }
    }

    #[test]
    fn detect_allows_widening_a_literal_union() {
        let old = one_field_schema("items", "priority", union_of(&["low", "medium", "high"]));
        let new = one_field_schema(
            "items",
            "priority",
            union_of(&["low", "medium", "high", "critical"]),
        );
        assert!(detect_destructive_changes(&old, &new).is_ok());
    }

    #[test]
    fn detect_rejects_narrowing_a_literal_union() {
        let old = one_field_schema(
            "items",
            "priority",
            union_of(&["low", "medium", "high", "critical"]),
        );
        let new = one_field_schema("items", "priority", union_of(&["low", "medium", "high"]));
        let err = detect_destructive_changes(&old, &new).expect_err("narrowing rejected");
        assert!(
            err.message
                .contains("changed type of field 'items.priority'"),
            "{}",
            err.message
        );
    }

    #[test]
    fn detect_rejects_a_scalar_type_change() {
        let old = one_field_schema("items", "qty", FieldType::Number);
        let new = one_field_schema("items", "qty", FieldType::String);
        let err = detect_destructive_changes(&old, &new).expect_err("scalar swap rejected");
        assert!(
            err.message.contains("changed type of field"),
            "{}",
            err.message
        );
    }

    #[test]
    fn detect_still_rejects_a_removed_field() {
        let old = one_field_schema("items", "qty", FieldType::Number);
        let new = SchemaDef {
            tables: single_table("items", BTreeMap::new()),
        };
        let err = detect_destructive_changes(&old, &new).expect_err("field removal rejected");
        assert!(
            err.message.contains("removed field 'items.qty'"),
            "{}",
            err.message
        );
    }

    /// ARC-007: physical names must stay within Postgres's 63-byte NAMEDATALEN
    /// even for the LONGEST identifier the schema validators admit, and must
    /// be lowercased. The cap holds compositionally today (2-byte prefix +
    /// `MAX_*_NAME_LEN`); this pins it against the constants themselves, so
    /// raising any `MAX_*` limit (a documented no-go) or lengthening a prefix
    /// breaks this test instead of silently letting Postgres truncate two
    /// distinct identifiers into a collision.
    #[test]
    fn physical_names_of_max_length_inputs_stay_within_pg_63_byte_cap() {
        use crate::schema::{MAX_FIELD_NAME_LEN, MAX_INDEX_NAME_LEN, MAX_TABLE_NAME_LEN};

        let max_table = "a".repeat(MAX_TABLE_NAME_LEN);
        let max_field = "b".repeat(MAX_FIELD_NAME_LEN);
        let max_index = "c".repeat(MAX_INDEX_NAME_LEN);

        for name in [
            pg_table(&max_table),
            pg_col(&max_field),
            pg_search_col(&max_index),
            pg_vector_col(&max_index),
            pg_sequence(&max_table),
        ] {
            assert!(
                name.len() <= 63,
                "physical name {name:?} is {} bytes — over Postgres's 63-byte identifier cap",
                name.len()
            );
            assert_eq!(
                name,
                name.to_lowercase(),
                "physical names must be lowercased"
            );
        }

        // Compound index identifiers (`i_{table}_{index}`) are enforced at
        // compile time by the `const _` assert next to the constructors
        // above; this test covers the constructed names themselves.
    }
}
