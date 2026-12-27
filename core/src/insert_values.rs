//! Per-table insert restriction on a machine token, shared by the server and
//! the Rust client.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// The insert rules of a machine token, keyed by table name.
pub type InsertValues = BTreeMap<String, InsertRule>;

/// On the table it is keyed by, the token may only insert documents whose
/// `field` is one of `values`, and may make no other document write there —
/// e.g. `{"field":"kind","values":["gate_result","agent_wait"]}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InsertRule {
    /// The document field the rule reads.
    pub field: String,
    /// The accepted string values of that field.
    pub values: Vec<String>,
}
