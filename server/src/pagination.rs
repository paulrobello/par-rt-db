//! Cursor pagination primitives — base64 encode/decode of the sort-key array
//! `[index values..., created_at, id]`. Cursors are opaque to clients and
//! round-tripped by the `paginate` terminal in `query`; `created_at`/`id` are
//! appended to make the ordering total so a paged scan is stable under writes.

use crate::error::RtDbError;
use base64::{Engine, engine::general_purpose::STANDARD as BASE64};
use serde_json::Value;

/// Encode a cursor from an array of values: [index values..., created_at, id]
pub fn encode_cursor(values: &[Value]) -> Result<String, RtDbError> {
    let json = serde_json::to_string(values).map_err(|e| {
        tracing::error!(error = %e, "failed to encode cursor");
        RtDbError::internal("failed to encode cursor")
    })?;
    Ok(BASE64.encode(json))
}

/// The decoder's own text stays in the log (RT-628).
fn invalid_cursor(error: impl std::fmt::Display) -> RtDbError {
    tracing::debug!(%error, "invalid cursor");
    RtDbError::bad_request("invalid cursor")
}

/// Decode a cursor into an array of values
pub fn decode_cursor(cursor: &str) -> Result<Vec<Value>, RtDbError> {
    let json = BASE64.decode(cursor).map_err(invalid_cursor)?;
    let json_str = std::str::from_utf8(&json).map_err(invalid_cursor)?;
    let values: Vec<Value> = serde_json::from_str(json_str).map_err(invalid_cursor)?;
    Ok(values)
}
