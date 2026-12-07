//! Route-scan helpers shared by `openapi_drift` and
//! `unauthenticated_routes_test`: axum has no public route introspection, so
//! the registered paths are recovered by scanning `server/src/**/*.rs`.

use std::path::{Path, PathBuf};

pub fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) => panic!("cannot read {}: {e}", dir.display()),
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_rs_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

/// Extract every `.route("…"…)` path literal, tolerating the multi-line
/// `.route(\n "path",` form used where the method chain wraps.
pub fn scan_route_paths(source: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = source;
    while let Some(idx) = rest.find(".route(") {
        let after = &rest[idx + ".route(".len()..];
        let trimmed = after.trim_start_matches([' ', '\t', '\r', '\n']);
        if let Some(stripped) = trimmed.strip_prefix('"')
            && let Some(end) = stripped.find('"')
        {
            out.push(stripped[..end].to_string());
        }
        rest = after;
    }
    out
}
