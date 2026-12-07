//! Shared server utilities: millisecond timestamps (`now_ms`), UUIDv7 id
//! minting (`new_id`), SHA-256 hex digests (`sha256_hex`), random tokens
//! (`random_token`), and the per-database schema cache ([`SchemaCache`]).
//! Historical call sites reach these through `crate::db`'s re-exports.

#![warn(missing_docs)]

use std::sync::Arc;

use rand::Rng;
use rand::rand_core::UnwrapErr;
use rand::rngs::SysRng;
use sha2::{Digest, Sha256};
use sqlx::PgPool;

use crate::db::load_schema;
use crate::error::RtDbError;
use crate::schema::SchemaDef;

/// Current wall-clock time as milliseconds since the Unix epoch. Returns 0 if
/// the system clock is set before the epoch.
pub fn now_ms() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Mints a document or row id: a UUIDv7 in 32-char lowercase simple form, so
/// ids sort roughly by creation time.
pub fn new_id() -> String {
    uuid::Uuid::now_v7().simple().to_string()
}

/// Mints a random (version 4) 32-hex id from the OS CSPRNG, for ids that act as
/// a credential. Unlike [`new_id`], whose UUIDv7 leaks its creation time and
/// carries a predictable millisecond prefix, 122 of these bits are random. Same
/// 32-hex shape as `new_id`, so existing v7 ids stay valid alongside it.
pub fn new_random_id() -> String {
    let mut bytes = [0u8; 16];
    UnwrapErr(SysRng).fill_bytes(&mut bytes);
    uuid::Builder::from_random_bytes(bytes)
        .into_uuid()
        .simple()
        .to_string()
}

/// Lowercase hex SHA-256 digest of the UTF-8 bytes of `s`.
pub fn sha256_hex(s: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(s.as_bytes());
    hex::encode(hasher.finalize())
}

/// Mints a 64-hex-char (256-bit) token from the OS CSPRNG. Backs session
/// tokens, machine tokens, OAuth state, and CSRF nonces — all security
/// values (SEC-206: the OS CSPRNG, `SysRng`, by contract, not just in practice).
pub fn random_token() -> String {
    let mut bytes = [0u8; 32];
    UnwrapErr(SysRng).fill_bytes(&mut bytes);
    hex::encode(bytes)
}

/// In-memory cache of pushed schemas, keyed by database name, backed by Postgres
/// as the source of truth (see `load_schema`). Bounded by a max entry count via
/// `moka` (ARC-119): a multi-tenant instance that creates and drops databases
/// no longer grows this map indefinitely — `moka`'s LRU eviction reclaims the
/// least-recently-used schema when the cap is reached, and the next `get` for an
/// evicted db transparently reloads from Postgres. `moka::future::Cache` is
/// cheaply cloneable (internal `Arc` handle), so `#[derive(Clone)]` is a ref
/// bump — same shape the in-tree `image_transform::TransformCache` uses.
#[derive(Clone)]
pub struct SchemaCache {
    cache: moka::future::Cache<String, Arc<SchemaDef>>,
}

/// Default max entry count when constructed via [`SchemaCache::new`] or
/// [`SchemaCache::default`]. Production wiring ([`SchemaCache::with_capacity`])
/// reads `RTDB_SCHEMA_CACHE_MAX_ENTRIES` so operators of very large multi-tenant
/// instances can raise it.
const DEFAULT_SCHEMA_CACHE_MAX_ENTRIES: u64 = 1024;

/// Upper bound on how long a cached schema outlives its last load. Cross-replica
/// invalidation is NOTIFY-driven and LISTEN/NOTIFY has no replay, so this bounds
/// the staleness a lost notification could otherwise leave in place. A reload is
/// one indexed read.
const SCHEMA_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(300);

impl SchemaCache {
    /// Constructs a cache with the default entry cap
    /// (`DEFAULT_SCHEMA_CACHE_MAX_ENTRIES`). Kept parameterless so existing
    /// test call sites are unchanged; production uses [`Self::with_capacity`].
    pub fn new() -> Self {
        Self::with_capacity(DEFAULT_SCHEMA_CACHE_MAX_ENTRIES)
    }

    /// Constructs a cache bounded to `max_entries` schemas (LRU-evicted past the
    /// cap). `max_entries == 0` is treated as unbounded — moka's behavior when
    /// no `max_capacity` is set — preserving the prior unbounded semantics for
    /// operators who explicitly disable eviction.
    pub fn with_capacity(max_entries: u64) -> Self {
        let mut builder = moka::future::Cache::builder().time_to_live(SCHEMA_CACHE_TTL);
        if max_entries > 0 {
            builder = builder.max_capacity(max_entries);
        }
        Self {
            cache: builder.build(),
        }
    }

    /// Returns the cached schema for `db`, loading it from Postgres on a miss.
    ///
    /// # Errors
    ///
    /// `NOT_FOUND` when no schema has been pushed for `db`, or the error from
    /// the Postgres load.
    pub async fn get(&self, pool: &PgPool, db: &str) -> Result<Arc<SchemaDef>, RtDbError> {
        if let Some(schema) = self.cache.get(db).await {
            return Ok(schema);
        }

        let schema = load_schema(pool, db)
            .await?
            .ok_or_else(|| RtDbError::not_found("no schema pushed"))?;
        let schema = Arc::new(schema);
        self.cache.insert(db.to_string(), schema.clone()).await;
        Ok(schema)
    }

    /// Stores `schema` as the cached schema for `db`, replacing any entry.
    pub async fn put(&self, db: &str, schema: SchemaDef) {
        self.cache.insert(db.to_string(), Arc::new(schema)).await;
    }

    /// Drops any cached schema for `db`, forcing the next `get` to reload from
    /// Postgres. Used when a write to `db`'s schema may have partially applied
    /// outside the cache's knowledge (e.g. `snapshot::import_database` failing
    /// after its internal `push_schema` already committed) — safe to call even
    /// when nothing is cached.
    pub async fn invalidate(&self, db: &str) {
        self.cache.invalidate(db).await;
    }

    /// Drops every cached schema. The schema listener calls this after a LISTEN
    /// reconnect: invalidations published during the gap are gone, so no entry
    /// can be trusted, and the next `get` per database reloads from Postgres.
    pub fn invalidate_all(&self) {
        self.cache.invalidate_all();
    }
}

impl Default for SchemaCache {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_random_id_is_a_v4_uuid_in_the_same_32_hex_shape_as_new_id() {
        let id = new_random_id();
        assert_eq!(id.len(), new_id().len());
        assert!(id.bytes().all(|b| b.is_ascii_hexdigit()));
        let parsed = uuid::Uuid::parse_str(&id).expect("parse as uuid");
        assert_eq!(parsed.get_version_num(), 4, "version nibble must be 4");
        assert_ne!(id, new_random_id(), "ids must not repeat");
    }
}
