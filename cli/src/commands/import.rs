//! `rtdb import` — bulk-load a JSONL file into one table of `--db` with a
//! normal machine token. One JSON object per line, wrapped into bounded
//! insert/upsert transactions that respect the server's per-txn step caps
//! (`MAX_STEPS` = 1024 on the server), progress on stderr, non-zero exit on
//! the first failed batch with the offending line range — earlier committed
//! batches stay committed (documented, not rolled back). The failure message
//! prints the exact `--start-line` invocation that resumes from the failed
//! batch's first line, skipping every already-committed line before it.
//! `--dry-run` fetches the pushed schema (`GET /api/db/{db}/schema`) and
//! validates every line with the rust client's `validate_insert_doc`, which
//! fills the fields the server fills at insert before checking the document,
//! without writing anything. The one field it cannot fill is the `ownerField`
//! the server stamps for a scoped token.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::path::Path;

use anyhow::{Context, Result, anyhow};
use par_rt_db_client::in_memory::validate_value;
use par_rt_db_client::schema::{SchemaDef, TableDef};
use par_rt_db_client::{FilterExpr, Mutation, Paginated, TableQuery};
use serde_json::Value;

use crate::args::Cli;
use crate::output::map_err;

use super::{data_client, require_db, require_token};

/// Default batch size: lines per transaction. Leaves a wide margin under the
/// server's 1024-step cap, since every imported line is exactly one step.
pub(crate) const DEFAULT_BATCH: usize = 500;

/// Hard batch ceiling — above the server's 1024 `MAX_STEPS` a transaction is
/// rejected wholesale, so clamping here turns that into a local argument error.
pub(crate) const MAX_BATCH: usize = 1000;

/// Page size of the `skip` key lookup: the server's result cap.
const LOOKUP_PAGE: u32 = 4096;

/// What happens when an imported row already exists. `Insert` is the default;
/// the two upsert modes key on `--key` (a single-field index).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// Plain insert steps; the server mints ids.
    Insert,
    /// Upsert steps: on a `--key` match, merge the whole body into the row.
    Update,
    /// Lines whose `--key` already matches a row are not sent. The rest are
    /// upserts with an empty patch, so a row created after the lookup is not
    /// overwritten.
    Skip,
}

/// A parsed line: its 1-based line number in the file (blank lines are
/// skipped but keep counting) plus the JSON object it holds.
type Line = (usize, Value);

/// `run_import`'s arguments, straight from the parsed CLI flags. Grouped into
/// a struct (rather than seven positional parameters) so `resume_command`
/// can echo them back verbatim on a batch failure.
pub(crate) struct ImportArgs<'a> {
    pub(crate) table: &'a str,
    pub(crate) file: &'a Path,
    pub(crate) on_conflict: Option<&'a str>,
    pub(crate) key: Option<&'a str>,
    pub(crate) batch: usize,
    pub(crate) start_line: Option<usize>,
    pub(crate) dry_run: bool,
}

pub(crate) async fn run_import(cli: &Cli, args: ImportArgs<'_>) -> Result<()> {
    let ImportArgs {
        table,
        file,
        on_conflict,
        key,
        batch,
        start_line,
        dry_run,
    } = args;
    let db = require_db(cli)?;
    let token = require_token(cli)?;
    let mode = resolve_mode(on_conflict, key)?;
    let batch = batch.clamp(1, MAX_BATCH);
    let content =
        std::fs::read_to_string(file).with_context(|| format!("reading {}", file.display()))?;
    let mut lines = parse_jsonl(&content)?;
    if let Some(start_line) = start_line {
        lines.retain(|(n, _)| *n >= start_line);
    }
    let client = data_client(cli, &db, &token);

    // `--dry-run` needs the schema; `Skip`/`Update` need it to resolve the
    // index backing `--key`. Plain insert mode validates server-side and
    // needs no extra round trip.
    let schema = if dry_run || mode != Mode::Insert {
        Some(
            client
                .fetch_schema()
                .await
                .map_err(map_err)
                .context("fetching the pushed schema")?,
        )
    } else {
        None
    };

    if dry_run {
        let Some(schema) = schema else {
            anyhow::bail!("dry run requires the schema but it was not fetched");
        };
        let table_def = resolve_table(&schema, table)?;
        for (n, doc) in &lines {
            validate_line(table_def, mode, key, doc).map_err(|e| anyhow!("line {n}: {e}"))?;
        }
        println!(
            "{} lines valid against table '{table}' (dry run — nothing written)",
            lines.len()
        );
        return Ok(());
    }

    if lines.is_empty() {
        eprintln!(
            "import: nothing to do — no document lines in {}",
            file.display()
        );
        return Ok(());
    }

    // Plain insert mode never resolves an index; the upsert modes required a
    // schema above, so the key index is resolved from it.
    let key_index = match (mode, key) {
        (Mode::Insert, _) => None,
        (_, Some(key)) => {
            let Some(schema) = schema.as_ref() else {
                anyhow::bail!("upsert mode requires the schema but it was not fetched");
            };
            Some(resolve_key_index(schema, table, key)?)
        }
        (_, None) => unreachable!("resolve_mode pairs every non-insert mode with a key"),
    };

    let total = lines.len();
    let total_batches = total.div_ceil(batch);
    for (i, chunk) in lines.chunks(batch).enumerate() {
        let first = chunk[0].0;
        let last = chunk[chunk.len() - 1].0;
        let failed = |e| {
            let resume = resume_command(table, file, on_conflict, key, batch, first);
            anyhow!(
                "batch {}/{total_batches} (lines {first}-{last}) failed: {}\nBatches before this one remain committed; fix the file (or re-run with --dry-run to find the first bad line), then resume with:\n  {resume}",
                i + 1,
                map_err(e)
            )
        };
        let mut send = Cow::Borrowed(chunk);
        if let (Mode::Skip, Some(key), Some(schema)) = (mode, key, schema.as_ref()) {
            let field = resolve_table(schema, table)?.fields.get(key);
            // A value of the wrong type stays out of the lookup, so that the
            // upsert reports it as it always has.
            let values: Vec<Value> = chunk
                .iter()
                .filter_map(|(_, doc)| doc.get(key))
                .filter(|v| !v.is_null() && field.is_some_and(|ty| validate_value(ty, v)))
                .cloned()
                .collect();
            // Paginated because a non-unique key can match more rows than one
            // collect returns, and a cut-off count of 1 would hide the clash.
            let mut rows: Vec<Value> = Vec::new();
            let mut cursor: Option<String> = None;
            while !values.is_empty() {
                let lookup = TableQuery::new(table)
                    .filter(FilterExpr::In {
                        field: key.to_string(),
                        values: values.clone(),
                    })
                    .fields(&[key])
                    .paginate(cursor.as_deref(), LOOKUP_PAGE);
                let page: Paginated<Value> = client.run(lookup).await.map_err(failed)?;
                rows.extend(page.docs);
                cursor = page.next_cursor;
                if cursor.is_none() {
                    break;
                }
            }
            send = Cow::Owned(lines_to_skip_upsert(chunk, key, &rows));
        }
        if !send.is_empty() {
            let txn = build_txn(table, mode, key_index.as_deref(), key, &send)?;
            client.mutate(&txn, None).await.map_err(failed)?;
        }
        eprintln!(
            "import: batch {}/{total_batches} committed ({}/{} rows)",
            i + 1,
            ((i + 1) * batch).min(total),
            total
        );
    }
    eprintln!("import: done — {total} rows into {db}.{table}");
    Ok(())
}

/// The lines of a `skip` batch that still need their upsert: not those whose
/// key matches exactly one of `rows`, nor those repeating an earlier line's
/// key. A key matching several rows is sent, so the server aborts the batch.
fn lines_to_skip_upsert(chunk: &[Line], key: &str, rows: &[Value]) -> Vec<Line> {
    // Numbers compare by value (1 and 1.0 are one key); int64 keys are
    // decimal strings on both sides.
    let repr = |v: &Value| match v.as_f64() {
        Some(n) => (n + 0.0).to_string(),
        None => v.to_string(),
    };
    let mut matches: HashMap<String, usize> = HashMap::new();
    for value in rows.iter().filter_map(|row| row.get(key)) {
        *matches.entry(repr(value)).or_default() += 1;
    }
    let mut seen = HashSet::new();
    chunk
        .iter()
        .filter(|(_, doc)| match doc.get(key).filter(|v| !v.is_null()) {
            Some(value) => {
                let k = repr(value);
                matches.get(&k) != Some(&1) && seen.insert(k)
            }
            None => true,
        })
        .cloned()
        .collect()
}

/// The exact `rtdb import` invocation that resumes from a failed batch's
/// first line — reusing whatever `--on-conflict`/`--key`/`--batch` flags this
/// run was given, so the operator can copy the line verbatim rather than
/// reconstruct it from prose. `--url`/`--db`/`--token` are omitted: they are
/// normally supplied via env (`RTDB_URL`/`RTDB_DB`/`RTDB_TOKEN`), and this run
/// already proves whatever combination the operator is using works.
fn resume_command(
    table: &str,
    file: &Path,
    on_conflict: Option<&str>,
    key: Option<&str>,
    batch: usize,
    start_line: usize,
) -> String {
    let mut cmd = format!(
        "rtdb import {} {} --start-line {start_line}",
        shell_arg(table),
        shell_arg(&file.display().to_string())
    );
    if let Some(on_conflict) = on_conflict {
        cmd.push_str(&format!(" --on-conflict {}", shell_arg(on_conflict)));
    }
    if let Some(key) = key {
        cmd.push_str(&format!(" --key {}", shell_arg(key)));
    }
    cmd.push_str(&format!(" --batch {batch}"));
    cmd
}

/// `arg` as one word of a POSIX shell command line, quoted only if it has to be.
fn shell_arg(arg: &str) -> Cow<'_, str> {
    let plain = |c: char| c.is_ascii_alphanumeric() || "_-./:=@%+,".contains(c);
    if !arg.is_empty() && arg.chars().all(plain) {
        Cow::Borrowed(arg)
    } else {
        Cow::Owned(format!("'{}'", arg.replace('\'', r"'\''")))
    }
}

/// Resolve `--on-conflict` / `--key` into a [`Mode`], rejecting the invalid
/// combinations before any I/O.
fn resolve_mode(on_conflict: Option<&str>, key: Option<&str>) -> Result<Mode> {
    match (on_conflict, key) {
        (None, Some(_)) => Err(anyhow!("--key requires --on-conflict update|skip")),
        (Some(_), None) => Err(anyhow!("--on-conflict requires --key <field>")),
        (Some(x), Some(_)) => match x {
            "update" => Ok(Mode::Update),
            "skip" => Ok(Mode::Skip),
            other => Err(anyhow!(
                "invalid --on-conflict '{other}' (expected 'update' or 'skip')"
            )),
        },
        (None, None) => Ok(Mode::Insert),
    }
}

/// Parse JSONL content into `(line number, object)` pairs. Blank lines are
/// skipped (but keep counting toward line numbers); anything else must be one
/// JSON object per line.
fn parse_jsonl(content: &str) -> Result<Vec<Line>> {
    let mut out = Vec::new();
    for (idx, line) in content.lines().enumerate() {
        let n = idx + 1;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let value: Value =
            serde_json::from_str(trimmed).with_context(|| format!("line {n}: invalid JSON"))?;
        if !value.is_object() {
            return Err(anyhow!("line {n}: every line must be a JSON object"));
        }
        out.push((n, value));
    }
    Ok(out)
}

fn resolve_table<'a>(schema: &'a SchemaDef, table: &str) -> Result<&'a TableDef> {
    schema.tables.get(table).ok_or_else(|| {
        anyhow!("table '{table}' is not in the pushed schema — push it first (rtdb push-schema)")
    })
}

/// One line's validation against the pushed schema: the server's insert stamps
/// and doc check (unknown/`_`-reserved fields, required fields, declared
/// types), plus the upsert modes' key presence.
fn validate_line(
    table_def: &TableDef,
    mode: Mode,
    key: Option<&str>,
    doc: &Value,
) -> Result<(), String> {
    if let Some(key) = key
        && mode != Mode::Insert
        && doc.get(key).is_none_or(Value::is_null)
    {
        return Err(format!("--key '{key}' is missing (or null) on this line"));
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
    par_rt_db_client::in_memory::validate_insert_doc(table_def, doc, now)
        .map_err(|e| format!("{}: {}", map_err_code(&e), e.message))
}

/// Serialize just the wire code of an `RtDbError` (mirrors `output::map_err`).
fn map_err_code(e: &par_rt_db_client::RtDbError) -> String {
    serde_json::to_value(e.code)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_else(|| format!("{:?}", e.code))
}

/// Resolve `--key` to the single-field btree index the server's upsert step
/// locates rows with. Search/vector and multi-field indexes are rejected
/// upfront — the server would reject the step later with a coarser error.
fn resolve_key_index(schema: &SchemaDef, table: &str, key: &str) -> Result<String> {
    let table_def = resolve_table(schema, table)?;
    table_def
        .indexes
        .iter()
        .find(|ix| !ix.search && ix.vector.is_none() && ix.fields.len() == 1 && ix.fields[0] == key)
        .map(|ix| ix.name.clone())
        .ok_or_else(|| {
            anyhow!(
                "--key '{key}' must name a single-field index on '{table}' (a unique index is recommended — a non-unique key aborts the batch when it matches several rows)"
            )
        })
}

fn build_txn(
    table: &str,
    mode: Mode,
    key_index: Option<&str>,
    key: Option<&str>,
    chunk: &[Line],
) -> anyhow::Result<par_rt_db_client::Transaction> {
    // resolve_mode pairs every non-insert mode with `--key`, and run_import
    // resolves the key index from the fetched schema before batching starts,
    // so both are known by the time the first chunk is built.
    let upsert_key = match (mode, key) {
        (Mode::Insert, _) => None,
        (_, Some(key)) => {
            let index = key_index.ok_or_else(|| {
                anyhow::anyhow!("upsert mode requires a resolved key index but none was resolved")
            })?;
            Some((key, index))
        }
        (_, None) => {
            anyhow::bail!("upsert mode requires --key but none was resolved");
        }
    };
    let mut m = Mutation::new();
    for (_, doc) in chunk {
        match upsert_key {
            // insert mode: `upsert_key` is None exactly when mode == Insert
            None => {
                m = m.insert(table, doc.clone());
            }
            Some((key, index)) => {
                let eq = [doc.get(key).cloned().unwrap_or(Value::Null)];
                let patch = match mode {
                    Mode::Update => doc.clone(),
                    _ => serde_json::json!({}),
                };
                m = m.upsert(table, index, &eq, doc.clone(), patch);
            }
        }
    }
    Ok(m.build())
}

#[cfg(test)]
mod tests {
    use super::*;
    use par_rt_db_client::schema::{FieldType, SchemaBuilder, TableBuilder};

    fn table_def() -> TableDef {
        // Built through the client's own DSL builder (TableDef has no
        // `Default`) — the same shape a pushed schema round-trips as.
        let schema = SchemaBuilder::new()
            .table(
                "items",
                TableBuilder::new()
                    .field("slug", FieldType::String)
                    .field("qty", FieldType::Number)
                    .index("by_slug", &["slug"])
                    .unique(),
            )
            .build();
        schema.tables.get("items").expect("items declared").clone()
    }

    #[test]
    fn parse_jsonl_numbers_lines_and_skips_blanks() {
        let content = "\n{\"a\":1}\n\n{\"b\":2}\nnot json\n";
        let err = parse_jsonl(content).unwrap_err().to_string();
        assert!(err.contains("line 5"), "got: {err}");

        let ok = parse_jsonl("{\"a\":1}\n\n{\"b\":2}\n").unwrap();
        assert_eq!(
            ok,
            vec![
                (1, serde_json::json!({"a":1})),
                (3, serde_json::json!({"b":2}))
            ]
        );
    }

    #[test]
    fn parse_jsonl_rejects_non_object_lines() {
        let err = parse_jsonl("[1,2]\n").unwrap_err().to_string();
        assert!(err.contains("line 1"), "got: {err}");
        assert!(err.contains("JSON object"), "got: {err}");
    }

    #[test]
    fn resume_command_reproduces_the_run_it_names() {
        let path = std::path::Path::new("seed.jsonl");
        assert_eq!(
            resume_command("items", path, None, None, 500, 501),
            "rtdb import items seed.jsonl --start-line 501 --batch 500"
        );
        assert_eq!(
            resume_command("items", path, Some("update"), Some("slug"), 250, 751),
            "rtdb import items seed.jsonl --start-line 751 --on-conflict update --key slug --batch 250"
        );
    }

    #[test]
    fn resume_command_quotes_what_a_shell_would_split_or_run() {
        for (file, quoted) in [
            ("my data/seed.jsonl", "'my data/seed.jsonl'"),
            ("o'brien.jsonl", r"'o'\''brien.jsonl'"),
            ("a;b.jsonl", "'a;b.jsonl'"),
            ("$(id).jsonl", "'$(id).jsonl'"),
            ("", "''"),
        ] {
            assert_eq!(
                resume_command("items", Path::new(file), None, None, 500, 501),
                format!("rtdb import items {quoted} --start-line 501 --batch 500")
            );
        }
        assert_eq!(
            resume_command("a b", Path::new("s"), Some("u p"), Some("k;"), 1, 2),
            "rtdb import 'a b' s --start-line 2 --on-conflict 'u p' --key 'k;' --batch 1"
        );
    }

    #[test]
    fn resolve_mode_rejects_partial_and_unknown_combinations() {
        assert!(resolve_mode(None, Some("k")).is_err());
        assert!(resolve_mode(Some("update"), None).is_err());
        assert!(resolve_mode(Some("replace"), Some("k")).is_err());
        assert!(matches!(resolve_mode(None, None), Ok(Mode::Insert)));
        assert!(matches!(
            resolve_mode(Some("skip"), Some("k")),
            Ok(Mode::Skip)
        ));
    }

    #[test]
    fn dry_run_validation_names_line_and_reason() {
        let table_def = table_def();
        // Unknown field → SCHEMA_VIOLATION from validate_doc.
        let err = validate_line(
            &table_def,
            Mode::Insert,
            None,
            &serde_json::json!({"slug": "a", "nope": 1}),
        )
        .unwrap_err();
        assert!(err.contains("SCHEMA_VIOLATION"), "got: {err}");
        // Upsert mode without the key on the line.
        let err = validate_line(
            &table_def,
            Mode::Update,
            Some("slug"),
            &serde_json::json!({"qty": 1}),
        )
        .unwrap_err();
        assert!(err.contains("--key 'slug'"), "got: {err}");
        // A good line passes.
        assert!(
            validate_line(
                &table_def,
                Mode::Insert,
                None,
                &serde_json::json!({"slug": "a", "qty": 1})
            )
            .is_ok()
        );
    }

    #[test]
    fn resolve_key_index_requires_single_field_btree() {
        let mut schema = SchemaDef::default();
        schema.tables.insert("items".to_string(), table_def());
        assert_eq!(
            resolve_key_index(&schema, "items", "slug").unwrap(),
            "by_slug"
        );
        let err = resolve_key_index(&schema, "items", "qty")
            .unwrap_err()
            .to_string();
        assert!(err.contains("single-field index"), "got: {err}");
        assert!(resolve_key_index(&schema, "other", "slug").is_err());
    }

    #[test]
    fn build_txn_emits_one_step_per_line() {
        let lines = vec![
            (1, serde_json::json!({"slug": "a", "qty": 1})),
            (2, serde_json::json!({"slug": "b", "qty": 2})),
        ];
        let insert_txn = build_txn("items", Mode::Insert, None, None, &lines).unwrap();
        assert_eq!(insert_txn.steps.len(), 2);

        let upsert_txn =
            build_txn("items", Mode::Update, Some("by_slug"), Some("slug"), &lines).unwrap();
        assert_eq!(upsert_txn.steps.len(), 2);
    }

    #[test]
    fn batch_argument_clamps_to_the_server_step_cap() {
        // MAX_BATCH must stay under the server's 1024-step transaction cap.
        const { assert!(MAX_BATCH < 1024) }
        assert_eq!(0usize.clamp(1, MAX_BATCH), 1);
        assert_eq!(50_000usize.clamp(1, MAX_BATCH), MAX_BATCH);
        assert_eq!(DEFAULT_BATCH, 500);
    }

    #[test]
    fn dry_run_accepts_rows_whose_missing_fields_the_server_fills() {
        let string = serde_json::json!({"type": "string"});
        let int64 = serde_json::json!({"type": "int64"});
        let number = serde_json::json!({"type": "number"});
        let cases = [
            serde_json::json!({"fields": {"s": string, "e": number},
                "indexes": [{"name": "by_e", "fields": ["e"]}],
                "ttl": {"field": "e", "defaultDurationMs": 1000}}),
            serde_json::json!({"fields": {"s": string, "e": int64},
                "indexes": [{"name": "by_e", "fields": ["e"]}],
                "ttl": {"field": "e", "defaultDurationMs": 1000}}),
            serde_json::json!({"fields": {"s": string, "u": number}, "indexes": [],
                "updatedAtField": "u"}),
            serde_json::json!({"fields": {"s": string, "st": string}, "indexes": [],
                "defaults": {"st": "open"}}),
            serde_json::json!({"fields": {"s": string, "q": int64}, "indexes": [],
                "autoIncrementField": "q"}),
            serde_json::json!({"fields": {"s": string, "c": string}, "indexes": [],
                "computed": {"c": {"op": "field", "field": "s"}}}),
        ];
        for case in cases {
            let def: TableDef = serde_json::from_value(case.clone()).unwrap();
            let ok = validate_line(&def, Mode::Insert, None, &serde_json::json!({"s": "a"}));
            assert_eq!(ok, Ok(()), "{case}");
            for bad in [
                serde_json::json!({}),
                serde_json::json!({"s": 1}),
                serde_json::json!({"s": "a", "nope": 1}),
            ] {
                assert!(
                    validate_line(&def, Mode::Insert, None, &bad).is_err(),
                    "{case} {bad}"
                );
            }
        }
    }

    #[test]
    fn skip_leaves_out_matched_and_repeated_keys() {
        let docs = [
            serde_json::json!({"k": 1}),
            serde_json::json!({"k": 2}),
            serde_json::json!({"k": 3}),
            serde_json::json!({"k": 3.0}),
            serde_json::json!({}),
        ];
        let chunk: Vec<Line> = docs.into_iter().enumerate().collect();
        let rows = [
            serde_json::json!({"k": 1.0}),
            serde_json::json!({"k": 2}),
            serde_json::json!({"k": 2}),
        ];
        let sent: Vec<usize> = lines_to_skip_upsert(&chunk, "k", &rows)
            .iter()
            .map(|(n, _)| *n)
            .collect();
        assert_eq!(sent, [1, 2, 4]);
    }
}
