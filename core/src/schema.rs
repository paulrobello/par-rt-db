//! Schema DSL type definitions -- `FieldType` (15 variants), `IndexDef` (btree /
//! full-text search / vector), `TtlDef`, `TableDef` (fields, indexes, per-row
//! `ownerField`/`collaboratorsField`/`authorize`, `ttl`), and `SchemaDef`. Wire
//! shapes use `#[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]`
//! and are mirrored field-for-field by the swift/ts/python client SDKs (the Rust
//! client and server share this one definition, ARC-004). Structural and
//! value-level validation stay in each crate (`server::schema::value`,
//! `rust-client::in_memory::validate`) since they carry crate-specific error
//! types.

use std::collections::BTreeMap;

use crate::wire::{FilterExpr, ValueExpr};

/// Referential action applied to child rows when the referenced parent row is
/// hard-deleted (FM-33). Carried on the CHILD table's `id` field as an
/// additive `onDelete` wire key (`cascade` | `restrict` | `setNull`); the
/// cascade executes app-level inside `execute_txn` (not a SQL FK) so every
/// cascaded row is a first-class `DocOp`. See
/// `docs/superpowers/specs/2026-08-16-cascade-delete-soft-delete-design.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OnDeleteAction {
    /// Delete the child rows too.
    Cascade,
    /// Block the parent delete while live children reference it (Conflict).
    Restrict,
    /// Clear the child's referencing field (the key is removed).
    SetNull,
}

/// A field's declared type — the wire shape shared with the server (tagged
/// `{"type": "..."}`, camelCase).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "camelCase", from = "FieldTypeWire")]
pub enum FieldType {
    /// JSON string.
    String,
    /// JSON number (f64).
    Number,
    /// JSON boolean.
    Boolean,
    /// JSON null.
    Null,
    /// Reference to a document in `table` (an id string on the wire).
    Id {
        /// The referenced table's name.
        table: String,
        /// `onDelete` referential action (FM-33). Legal only on a TOP-LEVEL
        /// field of the table (`Id` directly, or one `Optional` wrapping an
        /// `Id`). Omitted on the wire when `None`, so existing schemas
        /// deserialize unchanged.
        #[serde(default, rename = "onDelete", skip_serializing_if = "Option::is_none")]
        on_delete: Option<OnDeleteAction>,
    },
    /// Exactly one accepted literal value (enum-like).
    Literal {
        /// The accepted value.
        value: serde_json::Value,
    },
    /// `T | null`.
    Optional {
        /// The wrapped type.
        inner: Box<FieldType>,
    },
    /// Any one of the variants.
    Union {
        /// The accepted member types.
        variants: Vec<FieldType>,
    },
    /// Array of `element`.
    Array {
        /// The per-item type.
        element: Box<FieldType>,
    },
    /// Fixed-shape nested object.
    Object {
        /// The nested field names and types.
        fields: BTreeMap<String, FieldType>,
    },
    /// 64-bit integer (wire-encoded as a string to keep JSON precision).
    Int64,
    /// Binary payload (base64 on the wire).
    Bytes,
    /// Any JSON value.
    Any,
    /// Dynamic-key map with a uniform value type.
    Record {
        /// The per-value type.
        value: Box<FieldType>,
    },
    /// Embedding vector of fixed `dimensions` (pgvector).
    Vector {
        /// The fixed dimension count.
        dimensions: u32,
    },
}

impl FieldType {
    /// Shorthand for an id reference without an `onDelete` action.
    pub fn id(table: &str) -> Self {
        FieldType::Id {
            table: table.into(),
            on_delete: None,
        }
    }
    /// Declare the `onDelete` referential action on an id field (FM-33):
    /// `.on_delete(OnDeleteAction::Cascade)` after `FieldType::id(table)`.
    /// Only the `Id` variant carries the action — on any other variant this
    /// is a no-op (server push validation rejects a mis-placed `onDelete`
    /// anyway, and only a top-level `Id` or `Optional<Id>` is legal).
    pub fn on_delete(mut self, action: OnDeleteAction) -> Self {
        if let FieldType::Id { on_delete, .. } = &mut self {
            *on_delete = Some(action);
        }
        self
    }
    /// Wrap `inner` as `Optional`.
    pub fn optional(inner: FieldType) -> Self {
        FieldType::Optional {
            inner: Box::new(inner),
        }
    }
    /// A lone accepted literal value.
    pub fn literal(value: impl Into<serde_json::Value>) -> Self {
        FieldType::Literal {
            value: value.into(),
        }
    }
    /// A union over the given variants.
    pub fn union(variants: impl IntoIterator<Item = FieldType>) -> Self {
        FieldType::Union {
            variants: variants.into_iter().collect(),
        }
    }
    /// An array of `element`.
    pub fn array(element: FieldType) -> Self {
        FieldType::Array {
            element: Box::new(element),
        }
    }
    /// An embedding vector type of `dimensions`.
    pub fn vector(dimensions: u32) -> Self {
        FieldType::Vector { dimensions }
    }
}

/// Deserialization shadow of [`FieldType`]. serde enforces `deny_unknown_fields`
/// on an internally tagged enum only for struct variants, so the scalar unit
/// variants of `FieldType` would silently drop extra keys (RT-066: an
/// `{"type":"int64","optional":true}` stored as a required int64). Here every
/// scalar is an empty struct variant, which serde does check, and `FieldType`
/// deserializes through this type via `#[serde(from)]`. Keep the variants and
/// their attributes in lockstep with `FieldType`.
#[derive(serde::Deserialize)]
#[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]
enum FieldTypeWire {
    String {},
    Number {},
    Boolean {},
    Null {},
    Id {
        table: String,
        #[serde(default, rename = "onDelete")]
        on_delete: Option<OnDeleteAction>,
    },
    Literal {
        value: serde_json::Value,
    },
    Optional {
        inner: Box<FieldType>,
    },
    Union {
        variants: Vec<FieldType>,
    },
    Array {
        element: Box<FieldType>,
    },
    Object {
        fields: BTreeMap<String, FieldType>,
    },
    Int64 {},
    Bytes {},
    Any {},
    Record {
        value: Box<FieldType>,
    },
    Vector {
        dimensions: u32,
    },
}

impl From<FieldTypeWire> for FieldType {
    fn from(wire: FieldTypeWire) -> Self {
        match wire {
            FieldTypeWire::String {} => FieldType::String,
            FieldTypeWire::Number {} => FieldType::Number,
            FieldTypeWire::Boolean {} => FieldType::Boolean,
            FieldTypeWire::Null {} => FieldType::Null,
            FieldTypeWire::Id { table, on_delete } => FieldType::Id { table, on_delete },
            FieldTypeWire::Literal { value } => FieldType::Literal { value },
            FieldTypeWire::Optional { inner } => FieldType::Optional { inner },
            FieldTypeWire::Union { variants } => FieldType::Union { variants },
            FieldTypeWire::Array { element } => FieldType::Array { element },
            FieldTypeWire::Object { fields } => FieldType::Object { fields },
            FieldTypeWire::Int64 {} => FieldType::Int64,
            FieldTypeWire::Bytes {} => FieldType::Bytes,
            FieldTypeWire::Any {} => FieldType::Any,
            FieldTypeWire::Record { value } => FieldType::Record { value },
            FieldTypeWire::Vector { dimensions } => FieldType::Vector { dimensions },
        }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
/// One declared index on a table (btree, search, or vector).
#[serde(deny_unknown_fields)]
pub struct IndexDef {
    /// Index name (used in queries' `with_index`).
    pub name: String,
    /// The indexed field names, in key order.
    pub fields: Vec<String>,
    /// `true` marks a full-text search index: its text `fields` are tsvectorized
    /// into a generated column with a GIN index and ranked by `ts_rank` via the
    /// `search` query terminal. Omitted on the wire for ordinary btree indexes,
    /// so existing schemas (and client payloads carrying only `name`/`fields`)
    /// deserialize unchanged.
    #[serde(default, skip_serializing_if = "is_false")]
    pub search: bool,
    /// FM-30: `true` on a search index additionally builds a trigram GIN
    /// (`tg_<table>_<index>`) over its text `fields`, enabling `search`'s
    /// `mode: "trgm"` (substring/`ILIKE` matching ranked by `similarity()`)
    /// on this index. Legal only alongside `search: true`; meaningless
    /// otherwise. Create-time-only — deliberately NOT compared in
    /// `detect_destructive_changes` (like `softDelete`), because the
    /// server grandfathers it at push time for a search index that already
    /// carries a physical trigram index from before this flag existed (see
    /// `ddl.rs::push_schema`), so old and new always agree by the time the
    /// comparison would run. Omitted on the wire when `false`, so existing
    /// schemas deserialize unchanged.
    #[serde(default, skip_serializing_if = "is_false")]
    pub trgm: bool,
    /// When present, marks this as a vector index: `fields[0]` must name a
    /// `Vector { dimensions }` field whose dimensions match `vector.dimensions`,
    /// and `filter_fields` (if any) must be scalar-indexable columns used to
    /// pre-filter nearest-neighbor queries. Omitted on the wire for btree/search
    /// indexes, so existing schemas deserialize unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vector: Option<VectorIndexSpec>,
    /// `true` compiles to `CREATE UNIQUE INDEX`. Legal only on a plain btree
    /// index (rejected alongside `search`/`vector`). Omitted on the wire when
    /// false, so existing schemas deserialize unchanged.
    #[serde(default, skip_serializing_if = "is_false")]
    pub unique: bool,
    /// Optional partial-index predicate baked into `CREATE INDEX … WHERE`. Same
    /// `FilterExpr` type as the query-time `filter()` terminal, but compiled to
    /// literal SQL at DDL time (Postgres forbids bind params here). Omitted on
    /// the wire when `None`. Wire key is `where` (Rust keyword ⇒ raw identifier).
    #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
    pub r#where: Option<FilterExpr>,
    /// Optional full-text-search language for a search index: a Postgres
    /// `regconfig` name (e.g. `english`, `simple`, `spanish`) used to build the
    /// index's generated `tsvector` column and to parse `search`/`hybridSearch`
    /// query text, so non-English corpora get correct stemming and stop-words.
    /// Valid only on a search index; format-checked here and existence-checked
    /// against `pg_ts_config` at push time. Omitted on the wire when `None`, so
    /// existing schemas deserialize unchanged and behave exactly as today
    /// (`english`). See ENH-006.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
}

/// Distance metric for a vector index. Selects the pgvector opclass used to
/// build the HNSW index and the operator used to rank `vectorSearch`/hybrid
/// results. Wire form is lowercase (`cosine` | `l2` | `ip`); default `cosine`
/// (today's only behavior), omitted on the wire so existing schemas stay
/// byte-identical. See ENH-007.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DistanceMetric {
    /// Cosine distance (default).
    #[default]
    Cosine,
    /// Euclidean L2 distance.
    L2,
    /// Inner product.
    Ip,
}

impl DistanceMetric {
    /// pgvector access-method opclass for this metric (HNSW `CREATE INDEX`).
    pub fn opclass(self) -> &'static str {
        match self {
            Self::Cosine => "vector_cosine_ops",
            Self::L2 => "vector_l2_ops",
            Self::Ip => "vector_ip_ops",
        }
    }

    /// pgvector distance operator for this metric (`ORDER BY ... <op> $q`).
    pub fn distance_op(self) -> &'static str {
        match self {
            Self::Cosine => "<=>",
            Self::L2 => "<->",
            // Negative inner product; ascending order = most-similar-first,
            // consistent with `<=>`/`<->`.
            Self::Ip => "<#>",
        }
    }

    /// Returns `true` for the default metric, so `VectorIndexSpec` can omit it
    /// on the wire (backward compatible with pre-metric schemas).
    fn is_cosine(&self) -> bool {
        matches!(self, Self::Cosine)
    }
}

/// Declaration of a vector (approximate nearest-neighbor) index. Carried
/// alongside the btree/search knobs on `IndexDef`. Wire shape is camelCase
/// (`filterFields`, `metric`) to match the rest of the protocol.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
pub struct VectorIndexSpec {
    /// Vector dimension count.
    pub dimensions: u32,
    /// Scalar fields usable as eq-filters in `vectorSearch`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub filter_fields: Vec<String>,
    /// Distance metric used by this index (default `Cosine`). Omitted on the
    /// wire when `Cosine`, so existing schemas serialize identically.
    #[serde(default, skip_serializing_if = "DistanceMetric::is_cosine")]
    pub metric: DistanceMetric,
}

fn is_false(b: &bool) -> bool {
    !*b
}

/// Declarative document TTL (auto-expiry). `field` names a declared `number`
/// or `int64` field whose value is each document's absolute epoch-ms expiry; a
/// per-db reaper deletes rows whose value is in the past. `default_duration_ms`
/// stamps the field at insert time when the client omits it, in the field's
/// wire form (a decimal string for `int64`). See
/// `docs/superpowers/specs/2026-08-01-document-ttl-design.md`.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
pub struct TtlDef {
    /// The declared `number` or `int64` field holding each doc's epoch-ms expiry.
    pub field: String,
    /// Stamped at insert time when the document omits `field`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_duration_ms: Option<i64>,
}

/// Declarative per-field write constraints. Carried on `TableDef::constraints`
/// keyed by field name (the FM-32 table-level-map pattern — inline-per-field
/// would have required a `FieldDef` envelope through every `FieldType` site).
/// `min`/`max` are legal only on `number`/`int64` fields and compare
/// INCLUSIVELY (`v >= min && v <= max`); `minLength`/`maxLength`/`pattern` are
/// legal only on `string` fields (`pattern` is an unanchored search). Null and
/// absent values never violate a constraint. Bounds are JSON numbers — on an
/// `int64` field they must be integers so the i64 comparison stays exact.
/// Constraints are write-path only: they change no stored shape and are not
/// compared by `detect_destructive_changes` (like `softDelete`).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FieldConstraints {
    /// Inclusive lower bound (number/int64).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<serde_json::Number>,
    /// Inclusive upper bound (number/int64).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<serde_json::Number>,
    /// Inclusive minimum string length.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_length: Option<u64>,
    /// Inclusive maximum string length.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_length: Option<u64>,
    /// Unanchored regex the value must match (search, not full match).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern: Option<String>,
}

/// One table: fields, indexes, and opt-in per-row rules / TTL / defaults.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableDef {
    /// Field name → declared type.
    pub fields: BTreeMap<String, FieldType>,
    /// Declared indexes, if any.
    #[serde(default)]
    pub indexes: Vec<IndexDef>,
    /// Opt-in per-row authorization: names a declared, string-compatible
    /// field whose value is the owning user's `user_id`. When set, an
    /// authenticated user reads/mutates only their own rows on this table;
    /// machine tokens and scheduled jobs bypass. Server-enforced; clients
    /// only declare it. Additive — schemas without it deserialize unchanged.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "ownerField"
    )]
    pub owner_field: Option<String>,
    /// Opt-in extension of `owner_field` per-row authorization: names a declared
    /// array-of-strings (or array-of-id) field whose values are additional user
    /// ids that may read/mutate the row. When set alongside `owner_field`, a
    /// user may access a row if they are the owner OR appear in the array. May
    /// be declared alone (collaborators-only). Additive — schemas without it
    /// deserialize unchanged and behave exactly as owner-only.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "collaboratorsField"
    )]
    pub collaborators_field: Option<String>,
    /// Declarative document TTL. When `Some`, a per-db reaper deletes rows
    /// whose `ttl.field` value is in the past. Additive — schemas without it
    /// deserialize unchanged. See `TtlDef`.
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "ttl")]
    pub ttl: Option<TtlDef>,
    /// Server-stamped update timestamp (FM-36): names a declared
    /// `number`/`int64` field the server stamps with the current epoch-ms on
    /// every version-bumping write to the row — insert, patch, replace,
    /// upsert-update, patchByQuery, and cascade setNull — overwriting any
    /// client-supplied value (the `ownerField` authority model). Snapshot
    /// import replays stored docs verbatim and never re-stamps. Additive —
    /// schemas without it deserialize unchanged.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "updatedAtField"
    )]
    pub updated_at_field: Option<String>,
    /// Server-assigned per-table monotonic counter: names a declared `int64`
    /// field stamped from a per-table Postgres sequence on insert (and
    /// upsert's insert branch), overwriting any client-supplied value (the
    /// `ownerField` authority model). Immutable after insert — a patch or
    /// replace that changes the stored value is rejected. Legal in a unique
    /// index (the ticket-number guarantee). Gaps are possible on rolled-back
    /// transactions: sequences are not gap-free. Snapshot import replays
    /// stored values verbatim and repositions each sequence past the imported
    /// max, so numbering continues after a restore. Additive — schemas
    /// without it deserialize unchanged.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "autoIncrementField"
    )]
    pub auto_increment_field: Option<String>,
    /// Opt-in per-row authorization predicate (Model C). A general
    /// `FilterExpr` over this table's declared doc fields and the principal's
    /// markers (`{"$user":true}` / `{"$email":true}`). Enforced on the same
    /// read/write/subscription seams as `owner_field`; additive to it. When
    /// unset, behavior is unchanged. Marker values are valid only here —
    /// client `.filter()` queries reject them (Task 6, via
    /// `validate_filter_expr_fields` with `allow_principal_markers = false`).
    /// Server-validated at schema-push and migrate time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorize: Option<FilterExpr>,
    /// Field-level default values (FM-32). Applied to a NEW document
    /// (insert / replace / upsert-insert) when it omits the key; `patch`
    /// never re-applies, so clearing an optional field stays cleared.
    /// Values are literals validated at push time against the field's
    /// type. Stamped server values (ttl default, ownerField, authorize
    /// `$user`) win over a default on the same field. Additive — schemas
    /// without it deserialize unchanged.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub defaults: BTreeMap<String, serde_json::Value>,
    /// Declarative per-field write constraints: field name →
    /// [`FieldConstraints`]. Enforced on the write path only — every write
    /// that stores or patches a constrained field (insert, patch, replace,
    /// upsert both branches, patchByQuery, snapshot import, and the migrate
    /// `changeType` re-validation) fails with `SCHEMA_VIOLATION` when a
    /// non-null value violates one. Push-time validated: each key names a
    /// declared field, `min`/`max` sit only on `number`/`int64` fields,
    /// `minLength`/`maxLength`/`pattern` only on `string` (an invalid regex
    /// is a push error naming the field). Additive — schemas without it
    /// deserialize unchanged.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub constraints: BTreeMap<String, FieldConstraints>,
    /// Computed fields (ENH-028): field name → expression. The server
    /// re-evaluates each expression on every write and stores the result in
    /// the doc (overwriting any client-supplied value — the `ownerField`
    /// authority model); a null result removes the key. Push-time validation
    /// is `validate_computed`: keys must be declared non-stamped fields,
    /// referenced fields declared and non-computed, `Case.whens` reject
    /// principal markers, and a statically-known result kind must be
    /// acceptable to the field's type. Additive — schemas without it
    /// deserialize unchanged.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub computed: BTreeMap<String, ValueExpr>,
    /// Soft delete (FM-33): `Delete`/`DeleteByQuery` on this table stamp a
    /// real `deleted_at timestamptz` column (row persists, invisible to every
    /// read terminal and write lookup) instead of removing the row; unique
    /// indexes gain `AND "deleted_at" IS NULL` so soft-deleted rows never
    /// conflict; `Step::Undelete` restores. The TTL reaper still hard-deletes.
    /// Declaring it on an existing table is additive; dropping it is refused
    /// with `SCHEMA_VIOLATION` while the table holds a deleted row, which the
    /// reads would show again.
    /// Omitted on the wire when false, so existing schemas deserialize
    /// unchanged.
    #[serde(default, rename = "softDelete", skip_serializing_if = "is_false")]
    pub soft_delete: bool,
    /// Append-only table: `patch`, `adjustCounter`, `replace`, `upsert`,
    /// `upsertMany`, `delete`, `undelete`, `patchByQuery` and `deleteByQuery`
    /// steps targeting it fail with `SCHEMA_VIOLATION`; `insert`/`insertMany`
    /// stay allowed. Schema-driven removal stays sanctioned: the TTL reaper,
    /// `onDelete` cascade (cascade delete and cascade setNull reaching an
    /// insertOnly child) and the admin owner-bypass mutate route are exempt.
    /// Omitted on the wire when false, so existing schemas deserialize
    /// unchanged.
    #[serde(default, rename = "insertOnly", skip_serializing_if = "is_false")]
    pub insert_only: bool,
    /// Optional human-readable description of the table, surfaced by the
    /// dashboard's schema/data-browser views. Pure metadata: it changes no
    /// validation, no DDL, and is not compared by
    /// `detect_destructive_changes` (like `softDelete`), so editing it is an
    /// ordinary additive push. Omitted on the wire when `None`, so existing
    /// schemas (and old clients) deserialize unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Optional per-field descriptions keyed by field name (the FM-32
    /// table-level-map pattern — a map here avoids a description envelope
    /// through every `FieldType` variant, which carries
    /// `deny_unknown_fields`). Surfaced as column tooltips in the dashboard's
    /// data browser. Pure metadata like [`TableDef::description`]: no
    /// validation, no DDL, not compared by `detect_destructive_changes`.
    /// Omitted on the wire when empty, so existing schemas deserialize
    /// unchanged.
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        rename = "fieldDescriptions"
    )]
    pub field_descriptions: BTreeMap<String, String>,
}

/// A whole schema: named tables. Pushed via `POST /admin/push-schema`.
#[derive(Debug, Clone, PartialEq, Default, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchemaDef {
    /// Table name → definition.
    pub tables: BTreeMap<String, TableDef>,
}

/// Table and index names cap at 30 chars, and field names at 60 chars, so that
/// the DDL layer's physical names (`t_`/`f_` prefixes, `i_<table>_<index>`
/// composition, all lowercased) stay within Postgres's 63-byte identifier limit:
/// worst case `i_` + 30 + `_` + 30 = 63, exactly at the limit.
pub const MAX_TABLE_NAME_LEN: usize = 30;
/// See [`MAX_TABLE_NAME_LEN`].
pub const MAX_INDEX_NAME_LEN: usize = 30;
/// See [`MAX_TABLE_NAME_LEN`].
pub const MAX_FIELD_NAME_LEN: usize = 60;

/// Strips every `Id` variant's `on_delete` action (recursively through
/// `Optional`/`Union`/`Array`/`Record`/`Object`), keeping the referenced
/// `table`. Used by the additive-push comparison (`ddl::detect_destructive_changes`
/// and the advisory `schema_diff`) so adding or changing `onDelete` on an
/// existing field is additive, while changing the referenced table is still a
/// type change. A change to the action alters runtime delete behavior only —
/// no stored row shape — which is why it is not destructive.
pub fn strip_on_delete(ty: &FieldType) -> FieldType {
    match ty {
        FieldType::Id { table, .. } => FieldType::Id {
            table: table.clone(),
            on_delete: None,
        },
        FieldType::Optional { inner } => FieldType::Optional {
            inner: Box::new(strip_on_delete(inner)),
        },
        FieldType::Union { variants } => FieldType::Union {
            variants: variants.iter().map(strip_on_delete).collect(),
        },
        FieldType::Array { element } => FieldType::Array {
            element: Box::new(strip_on_delete(element)),
        },
        FieldType::Object { fields } => FieldType::Object {
            fields: fields
                .iter()
                .map(|(k, v)| (k.clone(), strip_on_delete(v)))
                .collect(),
        },
        FieldType::Record { value } => FieldType::Record {
            value: Box::new(strip_on_delete(value)),
        },
        other => other.clone(),
    }
}

/// Returns `true` when changing a field's declared type from `old` to `new` is a
/// safe widening — every value valid under `old` remains valid under `new`, so no
/// existing row is orphaned and no data migration is required. Two widenings are
/// recognized:
///
/// 1. Finite literal sets: a lone `Literal` or a `Union` whose variants are all
///    `Literal`s, where the new literal set is a superset of the old one (e.g.
///    adding a variant to an enum-like union).
/// 2. Object-shape widening: adding `Optional` fields to a nested object shape,
///    reached through one `Array` layer (the `array<object>` element shape) or on
///    a directly-nested `object` field. Every field present in `old` must still be
///    present in `new` and itself unchanged or a safe widening; every field only
///    in `new` must be `Optional`, so objects stored before the push — which
///    cannot carry the field — still validate (a missing `Optional` validates as
///    absent in every validator).
///
/// Every other type change — narrowing a union (drops a variant some rows may
/// hold), `union <-> scalar`, any scalar-type change, removing or retyping an
/// object field, adding a REQUIRED field to an object shape, and mixed-kind
/// unions — is NOT a widening and stays rejected by `detect_destructive_changes`.
pub fn is_widening_of(old: &FieldType, new: &FieldType) -> bool {
    if let (Some(old_vals), Some(new_vals)) = (literal_set(old), literal_set(new))
        && old_vals.iter().all(|old_v| new_vals.contains(old_v))
    {
        return true;
    }
    is_object_shape_widening(old, new)
}

/// The object-shape half of [`is_widening_of`]: `Array -> Array` recurses into
/// the element type (one layer — enough for `array<object>`), `Object -> Object`
/// compares field maps, anything else is not an object-shape widening.
fn is_object_shape_widening(old: &FieldType, new: &FieldType) -> bool {
    match (old, new) {
        (FieldType::Array { element: old_e }, FieldType::Array { element: new_e }) => {
            is_object_shape_widening(old_e, new_e)
        }
        (FieldType::Object { fields: old_fields }, FieldType::Object { fields: new_fields }) => {
            old_fields.iter().all(|(name, old_ty)| {
                new_fields
                    .get(name)
                    .is_some_and(|new_ty| !is_type_change_rejected(old_ty, new_ty))
            }) && new_fields.iter().all(|(name, new_ty)| {
                old_fields.contains_key(name) || matches!(new_ty, FieldType::Optional { .. })
            })
        }
        _ => false,
    }
}

/// The single shared classification of a field type change as rejected
/// (destructive) vs accepted (unchanged or safe widening): a change is
/// rejected only when the types differ apart from `Id.on_delete` AND the
/// change is not a safe widening ([`is_widening_of`]). Both consumers of this
/// predicate — the push path (`engine::detect_destructive_changes`) and the
/// advisory preview path (`schema_diff::diff`) — must call this one function
/// so the two endpoints cannot disagree.
pub fn is_type_change_rejected(old: &FieldType, new: &FieldType) -> bool {
    strip_on_delete(new) != strip_on_delete(old) && !is_widening_of(old, new)
}

/// Finite set of accepted values for a literal-only type: `Some` for a lone
/// `Literal` or a `Union` whose variants are all `Literal`s; `None` for any other
/// type (unions mixing in non-literal variants, scalars, `Optional`, `Object`).
/// Variant order and duplicates are irrelevant — the result is used only for
/// membership tests. `serde_json::Value` is `PartialEq` but not `Ord`/`Hash`, so
/// this returns a `Vec<&Value>` for linear `.contains()` membership rather than a set.
pub fn literal_set(ty: &FieldType) -> Option<Vec<&serde_json::Value>> {
    match ty {
        FieldType::Literal { value } => Some(vec![value]),
        FieldType::Union { variants } => {
            let vals: Vec<&serde_json::Value> = variants
                .iter()
                .filter_map(|v| match v {
                    FieldType::Literal { value } => Some(value),
                    _ => None,
                })
                .collect();
            // Finite only when every variant is a Literal. An empty union is
            // refused so is_widening_of never returns a vacuous true for it
            // (empty unions are also rejected at validation time).
            if vals.len() == variants.len() && !variants.is_empty() {
                Some(vals)
            } else {
                None
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// RT-066: every scalar tag rejects an unknown key (serde does not enforce
    /// `deny_unknown_fields` for the unit variants of an internally tagged
    /// enum), names the offending key, and still parses bare and nested.
    #[test]
    fn scalar_field_types_reject_unknown_keys() {
        let scalars = [
            ("string", FieldType::String),
            ("number", FieldType::Number),
            ("boolean", FieldType::Boolean),
            ("null", FieldType::Null),
            ("int64", FieldType::Int64),
            ("bytes", FieldType::Bytes),
            ("any", FieldType::Any),
        ];
        for (tag, expected) in scalars {
            let bare: FieldType = serde_json::from_value(serde_json::json!({ "type": tag }))
                .unwrap_or_else(|e| panic!("bare {tag} must parse: {e}"));
            assert_eq!(bare, expected);
            assert_eq!(
                serde_json::to_value(&bare).unwrap(),
                serde_json::json!({ "type": tag })
            );

            let err = serde_json::from_value::<FieldType>(
                serde_json::json!({ "type": tag, "optional": true }),
            )
            .expect_err(&format!("{tag} with an extra key must be rejected"));
            assert!(err.to_string().contains("optional"), "{tag}: {err}");

            let nested = serde_json::json!({
                "type": "optional",
                "inner": { "type": tag, "bogus": 1 }
            });
            let err = serde_json::from_value::<FieldType>(nested)
                .expect_err(&format!("nested {tag} with an extra key must be rejected"));
            assert!(err.to_string().contains("bogus"), "nested {tag}: {err}");
        }
    }

    /// RT-066: the table-level parse (the shape push-schema receives) rejects
    /// a scalar field carrying an unknown key, while the compound shapes keep
    /// round-tripping (`onDelete` on an id, `optional` wrapping an id).
    #[test]
    fn table_def_rejects_scalar_unknown_key_and_keeps_compound_shapes() {
        let err = serde_json::from_value::<TableDef>(serde_json::json!({
            "fields": { "n": { "type": "int64", "optional": true } }
        }))
        .expect_err("unknown key on a scalar field must be rejected");
        assert!(err.to_string().contains("optional"), "{err}");

        let ok: TableDef = serde_json::from_value(serde_json::json!({
            "fields": {
                "owner": { "type": "id", "table": "users", "onDelete": "cascade" },
                "maybe": { "type": "optional", "inner": { "type": "int64" } },
                "tags": { "type": "array", "element": { "type": "string" } }
            }
        }))
        .unwrap();
        assert_eq!(
            ok.fields["owner"],
            FieldType::id("users").on_delete(OnDeleteAction::Cascade)
        );
        let json = serde_json::to_value(&ok).unwrap();
        let again: TableDef = serde_json::from_value(json).unwrap();
        assert_eq!(again, ok);
    }

    /// Pins the wire contract of `TableDef::description` /
    /// `fieldDescriptions`: a description-less table serializes WITHOUT both
    /// keys (skip_serializing_if — the attribute has bitten this repo before
    /// via corpus drift), a described table serializes with the camelCase
    /// `fieldDescriptions` key, and both decode back value-identically.
    #[test]
    fn table_descriptions_wire_contract() {
        let plain = TableDef {
            fields: BTreeMap::from([("name".into(), FieldType::String)]),
            ..Default::default()
        };
        let json = serde_json::to_value(&plain).unwrap();
        assert!(json.get("description").is_none());
        assert!(json.get("fieldDescriptions").is_none());

        // Old-schema decode: a payload carrying the new keys decodes fine
        // (the keys are optional), and one without them decodes to None/empty.
        let decoded: TableDef =
            serde_json::from_value(serde_json::json!({"fields": {"name": {"type": "string"}}}))
                .unwrap();
        assert_eq!(decoded.description, None);
        assert!(decoded.field_descriptions.is_empty());

        let described = TableDef {
            fields: BTreeMap::from([("name".into(), FieldType::String)]),
            description: Some("Inventory items".into()),
            field_descriptions: BTreeMap::from([("name".into(), "Display name".into())]),
            ..Default::default()
        };
        let json = serde_json::to_value(&described).unwrap();
        assert_eq!(json["description"], "Inventory items");
        assert_eq!(json["fieldDescriptions"]["name"], "Display name");
        let round_tripped: TableDef = serde_json::from_value(json).unwrap();
        assert_eq!(round_tripped, described);
    }

    /// RT-106: unknown keys at every schema-nesting level are rejected, the
    /// way RT-066 rejected them on scalar field types — a misspelled
    /// `ownerField`/`softDelete`/`unique` must fail the push, not silently
    /// degrade the table. Legal shapes, including every optional knob, keep
    /// decoding.
    #[test]
    fn schema_containers_reject_unknown_keys() {
        let err = serde_json::from_value::<SchemaDef>(serde_json::json!({
            "tables": {}, "bogus": 1
        }))
        .expect_err("schema-root unknown key must be rejected");
        assert!(err.to_string().contains("bogus"), "{err}");

        for (key, value) in [
            ("ownerFeild", serde_json::json!("owner")),
            ("softdelete", serde_json::json!(true)),
        ] {
            let err = serde_json::from_value::<TableDef>(serde_json::json!({
                "fields": { "n": { "type": "string" } },
                key: value
            }))
            .expect_err("table unknown key must be rejected");
            assert!(err.to_string().contains(key), "{key}: {err}");
        }

        let err = serde_json::from_value::<IndexDef>(serde_json::json!({
            "name": "ix", "fields": ["n"], "uniq": true
        }))
        .expect_err("index unknown key must be rejected");
        assert!(err.to_string().contains("uniq"), "{err}");

        let err = serde_json::from_value::<VectorIndexSpec>(serde_json::json!({
            "dimensions": 3, "metric": "cosine", "filtrFields": ["n"]
        }))
        .expect_err("vector-spec unknown key must be rejected");
        assert!(err.to_string().contains("filtrFields"), "{err}");

        let err = serde_json::from_value::<TtlDef>(serde_json::json!({
            "field": "exp", "ttlDays": 7
        }))
        .expect_err("ttl unknown key must be rejected");
        assert!(err.to_string().contains("ttlDays"), "{err}");

        let ok: SchemaDef = serde_json::from_value(serde_json::json!({
            "tables": { "notes": {
                "fields": {
                    "owner": { "type": "string" },
                    "exp": { "type": "number" }
                },
                "indexes": [ {
                    "name": "by_owner", "fields": ["owner"], "unique": true,
                    "vector": { "dimensions": 3, "filterFields": ["owner"] }
                } ],
                "ownerField": "owner",
                "softDelete": true,
                "ttl": { "field": "exp", "defaultDurationMs": 60000 }
            } }
        }))
        .unwrap_or_else(|e| panic!("a fully-knobbed legal schema must parse: {e}"));
        let notes = &ok.tables["notes"];
        assert_eq!(notes.owner_field.as_deref(), Some("owner"));
        assert!(notes.soft_delete);
        assert!(notes.indexes[0].unique);
        assert_eq!(notes.ttl.as_ref().map(|t| t.field.as_str()), Some("exp"));
    }

    /// Descriptions are pure metadata: they must not affect the additive-push
    /// comparison — editing a description is not a destructive change, and a
    /// description-only change of the field types still classifies as
    /// unchanged.
    #[test]
    fn descriptions_do_not_affect_destructive_detection() {
        let base = TableDef {
            fields: BTreeMap::from([("name".into(), FieldType::String)]),
            ..Default::default()
        };
        let described = TableDef {
            description: Some("desc".into()),
            field_descriptions: BTreeMap::from([("name".into(), "d".into())]),
            ..base.clone()
        };
        let schema = |t: TableDef| SchemaDef {
            tables: BTreeMap::from([("items".into(), t)]),
        };
        let (old, new) = (schema(base), schema(described));
        assert_eq!(
            crate::engine::detect_destructive_changes(&old, &new),
            Ok(()),
            "adding descriptions must be additive"
        );
    }
}
