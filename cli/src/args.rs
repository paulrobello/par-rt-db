//! Argument definitions: the clap [`Cli`] parser, the [`Command`] /
//! [`WorkflowsCommand`] / [`SessionsCommand`] subcommand enums, and the
//! SEC-204 argv-secret predicate that warns when credentials are passed as
//! flags instead of env vars.

use clap::{CommandFactory, Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser, Debug)]
// term_width is pinned so `--help` output — and the README section generated
// from it by `gen-cli-docs` — is byte-identical regardless of terminal size.
#[command(
    name = "rtdb",
    version,
    about = "Operator + CI CLI for par-rt-db",
    term_width = 80
)]
pub(crate) struct Cli {
    /// Server base URL (e.g. https://rtdb.example.com).
    #[arg(long, env = "RTDB_URL")]
    pub(crate) url: String,

    /// Database name — used by `query`, `watch`, `mutate`, and `push-schema`.
    #[arg(long, env = "RTDB_DB")]
    pub(crate) db: Option<String>,

    /// Machine token for `query` / `watch` / `mutate`.
    #[arg(long, env = "RTDB_TOKEN", hide_env_values = true)]
    pub(crate) token: Option<String>,

    /// Instance admin key — bearer for every admin subcommand.
    #[arg(long, env = "RTDB_ADMIN_KEY", hide_env_values = true)]
    pub(crate) admin_key: Option<String>,

    #[command(subcommand)]
    pub(crate) command: Command,
}

/// The `rtdb` clap definition, shared by the shipped binary (`main` parses
/// through it) and the README generator (`cli/src/bin/gen-cli-docs.rs`), so
/// the documented reference and the real `--help` output come from one
/// source.
pub(crate) fn cli() -> clap::Command {
    Cli::command()
}

#[derive(Subcommand, Debug)]
pub(crate) enum Command {
    /// List every database on the instance. (admin)
    ListDbs,
    /// Create a new database. (admin)
    CreateDb {
        /// Database name to create.
        name: String,
    },
    /// Clone a database (schema + documents) into a new one. (admin)
    CloneDb {
        /// Source database to clone from.
        from: String,
        /// Destination database name (must not already exist).
        to: String,
    },
    /// Manage instance-wide PostgreSQL backups. (admin)
    Backup {
        #[command(subcommand)]
        command: BackupCommand,
    },
    /// Restore a backup into a fresh rtdb_restored_<stamp> database. (admin)
    Restore {
        /// Backup file name to restore.
        name: String,
        /// Typed confirmation — must equal the backup name.
        #[arg(long)]
        confirm: String,
    },
    /// Push a SchemaDef JSON file to `--db`. (admin)
    PushSchema {
        /// Path to a JSON file containing a `SchemaDef` (wire shape:
        /// `{"tables": {<name>: {"fields": {..}}}}`).
        file: PathBuf,
    },
    /// Mint a machine token for a database. (admin)
    MintToken {
        /// Database to mint the token for.
        db: String,
        /// Human-readable token name (e.g. "ci-seed").
        name: String,
    },
    /// Revoke a machine token by id. (admin)
    RevokeToken {
        /// Token id (`tok_…`) to revoke.
        id: String,
    },
    /// Manage active interactive sessions. (admin)
    Sessions {
        #[command(subcommand)]
        command: SessionsCommand,
    },
    /// Merge an anonymous user into a real one, synchronously. (admin)
    MergeUsers {
        /// Anonymous user id whose data is merged away.
        #[arg(long)]
        anon: String,
        /// Real user id that receives the anon user's data.
        #[arg(long)]
        real: String,
        /// Typed confirmation — must equal `--real`.
        #[arg(long)]
        confirm: String,
    },
    /// Run a Query JSON against `--db` and print the result. (machine token)
    Query {
        /// Query JSON, e.g. `{"table":"items","take":10}`. Prefix with `@` to
        /// read from a file (`@query.json`).
        query: String,
    },
    /// Tail a live Query against `--db`: print the initial result, then every
    /// subsequent update until Ctrl-C. (machine token)
    Watch {
        /// Query JSON, e.g. `{"table":"items","take":10}`. Prefix with `@` to
        /// read from a file (`@query.json`). Each result is printed as one
        /// compact JSON line (NDJSON) so the stream pipes into `jq`; `query`
        /// pretty-prints its single result instead.
        query: String,
    },
    /// Run a Transaction JSON against `--db` and print step results. (machine token)
    Mutate {
        /// Transaction JSON (`{"steps":[..]}`). Prefix with `@` to read from a
        /// file (`@seed.json`).
        txn: String,
    },
    /// Run N independent transactions against `--db` in one round trip
    /// (`/api/mutate-batch`); one failing entry does not roll back the
    /// others. (machine token)
    MutateBatch {
        /// JSON array of `{txn: <Transaction>, idempotencyKey?: string}`
        /// entries; any other name or type refuses the whole batch. Prefix with
        /// `@` to read from a file (`@batch.json`).
        txns: String,
    },
    /// Bulk-load a JSONL file into one table of `--db`: one JSON object per
    /// line, sent as bounded insert/upsert transactions with per-batch
    /// progress on stderr. (machine token)
    Import {
        /// Target table — must exist in the pushed schema.
        table: String,
        /// Path to a JSONL file: one JSON object per line. Blank lines are
        /// skipped but keep counting toward line numbers.
        file: PathBuf,
        /// What an existing row with the same `--key` value does: `update`
        /// merges the line's body into the row, `skip` leaves the row
        /// untouched. Omit to always insert (the server mints ids).
        #[arg(long)]
        on_conflict: Option<String>,
        /// The single-field index backing `--on-conflict` lookups; every
        /// line must carry this field. A unique index is recommended.
        #[arg(long)]
        key: Option<String>,
        /// Lines per transaction (default 500, capped at 1000 — the server
        /// rejects transactions over 1024 steps).
        #[arg(long)]
        batch: Option<usize>,
        /// Resume an import: skip every line before this 1-based line number
        /// (matching the numbers reported in progress and error messages).
        /// Pass the failing batch's first line to retry it in full — earlier
        /// committed batches are untouched either way.
        #[arg(long)]
        start_line: Option<usize>,
        /// Validate every line against the pushed schema without writing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Apply (or preview with `--dry-run`) a migration directives JSON file to
    /// `--db`. (admin)
    Migrate {
        /// Path to a JSON file containing a `MigrateRequestOwned` body (wire
        /// shape: `{"directives":[...], "dryRun"?: bool}`).
        file: PathBuf,
        /// Preview only — nothing is applied. The request's `dryRun` field is
        /// also honored; this flag forces it on.
        #[arg(long)]
        dry_run: bool,
    },
    /// Explain a Query's compiled SQL against `--db` without running it. (admin)
    Explain {
        /// Query JSON, e.g. `{"table":"items","take":10}`. Prefix with `@` to
        /// read from a file (`@query.json`).
        query: String,
    },
    /// List recent slow queries across the instance. (admin)
    SlowQueries {
        /// Filter to one database.
        #[arg(long)]
        db: Option<String>,
        /// Cap the result count.
        #[arg(long)]
        limit: Option<u32>,
    },
    /// Manage durable workflow runs in `--db`. (admin)
    Workflows {
        #[command(subcommand)]
        command: WorkflowsCommand,
    },
    /// Print one page of durable document changes as NDJSON. (machine token)
    Changes {
        /// Database name (falls back to the root --db or RTDB_DB).
        #[arg(long)]
        db: Option<String>,
        /// Resume strictly after this seq. Omit to start at the current head;
        /// pass 0 to read from the first op (expires once the log is trimmed).
        #[arg(long, value_parser = clap::value_parser!(i64).range(0..))]
        since: Option<i64>,
        /// Page size (server default applies when omitted, capped at 1000).
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..))]
        limit: Option<i64>,
        /// Tail until Ctrl-C, polling every two seconds once caught up. Errors stop the tail.
        #[arg(long)]
        follow: bool,
    },
    /// Inspect the instance-wide document op feed. (admin)
    Ops {
        #[command(subcommand)]
        command: OpsCommand,
    },
}

#[derive(Subcommand, Debug)]
pub(crate) enum BackupCommand {
    /// Start a backup asynchronously; poll `backup list` for completion.
    Create,
    /// List backup names, sizes, and timestamps; report running status on stderr.
    List,
    /// Download a backup to a new local file (never overwrites an existing file).
    Download {
        /// Backup file name on the server.
        name: String,
        /// Destination file path.
        file: PathBuf,
    },
    /// Delete a backup file from the server.
    Delete {
        /// Backup file name to delete.
        name: String,
        /// Typed confirmation — must equal the backup name.
        #[arg(long)]
        confirm: String,
    },
}

#[derive(Subcommand, Debug)]
pub(crate) enum OpsCommand {
    /// Tail the live op feed (`/admin/stream`): print every committed document
    /// op until Ctrl-C.
    Watch {
        /// Filter to one database. Omit to watch every database on the
        /// instance. This is the subcommand's own filter, not the global
        /// `--db`, matching `slow-queries`.
        #[arg(long)]
        db: Option<String>,
        /// Expand each event over multiple lines. The compact default is one
        /// JSON line per event (NDJSON), which is the form that pipes into
        /// `jq`/`while read`.
        #[arg(long)]
        pretty: bool,
    },
}

#[derive(Subcommand, Debug)]
pub(crate) enum WorkflowsCommand {
    /// List workflow runs in `--db`, newest first.
    List {
        /// Filter by run status:
        /// pending|running|waiting|success|failed|cancelled.
        #[arg(long)]
        status: Option<String>,
        /// Cap the result count (server default 100, capped at 500).
        #[arg(long)]
        limit: Option<u32>,
    },
    /// Print one workflow run: the info row plus the per-step outcome trail.
    Get {
        /// Workflow run id to fetch.
        #[arg(long)]
        id: String,
    },
    /// Start a new workflow run from a WorkflowSpec JSON file.
    Start {
        /// Path to a JSON file containing a `WorkflowSpec` (wire shape:
        /// `{"name": .., "steps": [{"txn": ..}]}`). An optional `@` prefix
        /// matches the `query`/`mutate` file convention.
        #[arg(long)]
        file: String,
    },
    /// Cancel a workflow run.
    Cancel {
        /// Workflow run id to cancel.
        #[arg(long)]
        id: String,
    },
    /// Deliver a named signal to a waiting run (releases an `awaitSignal`
    /// step).
    Signal {
        /// Workflow run id to signal.
        #[arg(long)]
        id: String,
        /// Signal name (must match the parked step's `awaitSignal.name`).
        #[arg(long)]
        name: String,
        /// Optional JSON payload for the signal, e.g. `'{"approvedBy":"u1"}'`.
        #[arg(long)]
        payload_json: Option<String>,
    },
}

#[derive(Subcommand, Debug)]
pub(crate) enum SessionsCommand {
    /// List active interactive sessions, newest-first.
    List {
        /// Filter by user id or email.
        #[arg(long)]
        user: Option<String>,
        /// Cap the result count (server default 200, clamped to [1, 1000]).
        #[arg(long)]
        limit: Option<u64>,
    },
    /// Revoke a single session by token hash, or every session for a user.
    Revoke {
        /// Token hash (sha256 digest) of the session to revoke. Mutually
        /// exclusive with `--user`.
        #[arg(long)]
        token_hash: Option<String>,
        /// Revoke every session for this user id. Mutually exclusive with
        /// `--token-hash`.
        #[arg(long)]
        user: Option<String>,
    },
}

/// SEC-204: `--token` / `--admin-key` values on the command line are visible
/// to every process on the host (`ps`) and persist in shell history. The
/// flags stay (scripts depend on them) — this only detects them so `main` can
/// point at the env vars, which clap treats as an equal source. Exact names
/// and their `=`-joined forms only, so sibling flags like `--token-hash`
/// never match.
pub(crate) fn secrets_on_argv<I, S>(args: I) -> bool
where
    I: IntoIterator<Item = S>,
    S: AsRef<std::ffi::OsStr>,
{
    use std::ffi::OsStr;
    args.into_iter().any(|a| {
        let a = a.as_ref();
        a == OsStr::new("--token")
            || a == OsStr::new("--admin-key")
            || a.to_string_lossy().starts_with("--token=")
            || a.to_string_lossy().starts_with("--admin-key=")
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    // SEC-204: the argv-secret warning must fire for --token/--admin-key in
    // either spaced or `=`-joined form, and not when credentials come from
    // the environment (no flag on the command line). Sibling flags like
    // --token-hash must not trigger it. (The eprintln itself is one line in
    // main over this predicate — the harness here can't capture stderr.)
    #[test]
    fn argv_secret_detection() {
        assert!(secrets_on_argv([
            "rtdb", "--token", "sekret", "query", "{}"
        ]));
        assert!(secrets_on_argv([
            "rtdb",
            "--admin-key",
            "sekret",
            "list-dbs"
        ]));
        assert!(secrets_on_argv(["rtdb", "--token=sekret", "query", "{}"]));
        assert!(secrets_on_argv(["rtdb", "--admin-key=sekret", "list-dbs"]));
        assert!(!secrets_on_argv(["rtdb", "--url", "http://x", "list-dbs"]));
        assert!(!secrets_on_argv([
            "rtdb",
            "--url",
            "http://x",
            "sessions",
            "revoke",
            "--token-hash",
            "abc",
        ]));
    }

    #[test]
    fn parses_backup_and_restore_subcommands() {
        for (verb, expected) in [("create", true), ("list", false)] {
            let cli = Cli::try_parse_from(["rtdb", "--url", "http://x", "backup", verb]).unwrap();
            assert!(
                matches!(
                    cli.command,
                    Command::Backup {
                        command: BackupCommand::Create
                    }
                ) == expected
            );
        }
        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "backup",
            "download",
            "dump.dump",
            "local.dump",
        ])
        .unwrap();
        assert!(
            matches!(cli.command, Command::Backup { command: BackupCommand::Download { name, file } } if name == "dump.dump" && file == *"local.dump")
        );
        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "backup",
            "delete",
            "dump.dump",
            "--confirm",
            "dump.dump",
        ])
        .unwrap();
        assert!(
            matches!(cli.command, Command::Backup { command: BackupCommand::Delete { name, confirm } } if name == confirm && name == "dump.dump")
        );
        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "restore",
            "dump.dump",
            "--confirm",
            "dump.dump",
        ])
        .unwrap();
        assert!(
            matches!(cli.command, Command::Restore { name, confirm } if name == confirm && name == "dump.dump")
        );
        for command in [
            vec!["restore", "dump.dump"],
            vec!["backup", "delete", "dump.dump"],
        ] {
            assert!(
                Cli::try_parse_from([vec!["rtdb", "--url", "http://x"], command].concat()).is_err()
            );
        }
    }

    #[test]
    fn parses_admin_subcommands() {
        let cli =
            Cli::try_parse_from(["rtdb", "--url", "http://x", "--admin-key", "k", "list-dbs"])
                .unwrap();
        assert!(matches!(cli.command, Command::ListDbs));
        assert_eq!(cli.url, "http://x");
        assert_eq!(cli.admin_key.as_deref(), Some("k"));

        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "--admin-key",
            "k",
            "create-db",
            "mydb",
        ])
        .unwrap();
        let Command::CreateDb { name } = cli.command else {
            panic!("expected CreateDb");
        };
        assert_eq!(name, "mydb");

        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "--admin-key",
            "k",
            "clone-db",
            "src",
            "dst",
        ])
        .unwrap();
        let Command::CloneDb { from, to } = cli.command else {
            panic!("expected CloneDb");
        };
        assert_eq!(from, "src");
        assert_eq!(to, "dst");

        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "--db",
            "d",
            "--admin-key",
            "k",
            "push-schema",
            "schema.json",
        ])
        .unwrap();
        let Command::PushSchema { file } = cli.command else {
            panic!("expected PushSchema");
        };
        assert_eq!(file, PathBuf::from("schema.json"));

        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "--admin-key",
            "k",
            "mint-token",
            "d",
            "ci",
        ])
        .unwrap();
        let Command::MintToken { db, name } = cli.command else {
            panic!("expected MintToken");
        };
        assert_eq!(db, "d");
        assert_eq!(name, "ci");

        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "--admin-key",
            "k",
            "revoke-token",
            "tok_1",
        ])
        .unwrap();
        let Command::RevokeToken { id } = cli.command else {
            panic!("expected RevokeToken");
        };
        assert_eq!(id, "tok_1");

        // `sessions list` parses with optional filters.
        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "--admin-key",
            "k",
            "sessions",
            "list",
            "--user",
            "u1",
            "--limit",
            "50",
        ])
        .unwrap();
        let Command::Sessions { command } = cli.command else {
            panic!("expected Sessions");
        };
        let SessionsCommand::List { user, limit } = command else {
            panic!("expected SessionsCommand::List");
        };
        assert_eq!(user.as_deref(), Some("u1"));
        assert_eq!(limit, Some(50));

        // `sessions revoke --token-hash` and `--user` both parse.
        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "--admin-key",
            "k",
            "sessions",
            "revoke",
            "--token-hash",
            "abc123",
        ])
        .unwrap();
        let Command::Sessions { command } = cli.command else {
            panic!("expected Sessions");
        };
        let SessionsCommand::Revoke { token_hash, user } = command else {
            panic!("expected SessionsCommand::Revoke");
        };
        assert_eq!(token_hash.as_deref(), Some("abc123"));
        assert_eq!(user, None);

        // `merge-users` parses its three required flags.
        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "--admin-key",
            "k",
            "merge-users",
            "--anon",
            "u-anon",
            "--real",
            "u-real",
            "--confirm",
            "u-real",
        ])
        .unwrap();
        let Command::MergeUsers {
            anon,
            real,
            confirm,
        } = cli.command
        else {
            panic!("expected MergeUsers");
        };
        assert_eq!(anon, "u-anon");
        assert_eq!(real, "u-real");
        assert_eq!(confirm, "u-real");
    }

    #[test]
    fn parses_query_and_mutate() {
        let q = r#"{"table":"items","take":5}"#;
        let cli = Cli::try_parse_from([
            "rtdb", "--url", "http://x", "--db", "d", "--token", "t", "query", q,
        ])
        .unwrap();
        let Command::Query { query } = cli.command else {
            panic!("expected Query");
        };
        assert_eq!(query, q);

        let txn = r#"{"steps":[{"op":"insert","table":"items","doc":{}}]}"#;
        let cli = Cli::try_parse_from([
            "rtdb", "--url", "http://x", "--db", "d", "--token", "t", "mutate", txn,
        ])
        .unwrap();
        let Command::Mutate { txn: t } = cli.command else {
            panic!("expected Mutate");
        };
        assert_eq!(t, txn);
    }

    #[test]
    fn parses_changes_flags_and_rejects_invalid_cursors() {
        let cli = Cli::try_parse_from([
            "rtdb", "--url", "http://x", "changes", "--db", "d", "--since", "0", "--limit", "500",
            "--follow",
        ])
        .expect("changes parses");
        assert!(matches!(cli.command, Command::Changes {
            db: Some(ref db), since: Some(0), limit: Some(500), follow: true,
        } if db == "d"));
        let cli =
            Cli::try_parse_from(["rtdb", "--url", "http://x", "changes"]).expect("defaults parse");
        assert!(matches!(
            cli.command,
            Command::Changes {
                db: None,
                since: None,
                limit: None,
                follow: false,
            }
        ));
        for flags in [["--since", "-1"], ["--limit", "0"]] {
            assert!(
                Cli::try_parse_from(["rtdb", "--url", "http://x", "changes", flags[0], flags[1],])
                    .is_err()
            );
        }
    }

    #[test]
    fn parses_watch() {
        // `watch` takes the same positional Query JSON as `query`, inline or
        // `@file`, and is credentialed with a machine token like `query`.
        for arg in [r#"{"table":"items","take":5}"#, "@query.json"] {
            let cli = Cli::try_parse_from([
                "rtdb", "--url", "http://x", "--db", "d", "--token", "t", "watch", arg,
            ])
            .unwrap();
            let Command::Watch { query } = cli.command else {
                panic!("expected Watch");
            };
            assert_eq!(query, arg);
        }
    }

    #[test]
    fn parses_import() {
        // Full form: every flag present.
        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "--db",
            "d",
            "--token",
            "t",
            "import",
            "items",
            "seed.jsonl",
            "--on-conflict",
            "update",
            "--key",
            "slug",
            "--batch",
            "250",
            "--start-line",
            "501",
            "--dry-run",
        ])
        .unwrap();
        let Command::Import {
            table,
            file,
            on_conflict,
            key,
            batch,
            start_line,
            dry_run,
        } = cli.command
        else {
            panic!("expected Import");
        };
        assert_eq!(table, "items");
        assert_eq!(file, PathBuf::from("seed.jsonl"));
        assert_eq!(on_conflict.as_deref(), Some("update"));
        assert_eq!(key.as_deref(), Some("slug"));
        assert_eq!(batch, Some(250));
        assert_eq!(start_line, Some(501));
        assert!(dry_run);

        // Bare form: positional table + file only.
        let cli = Cli::try_parse_from([
            "rtdb", "--url", "http://x", "--db", "d", "--token", "t", "import", "items", "f.jsonl",
        ])
        .unwrap();
        let Command::Import {
            on_conflict,
            key,
            batch,
            start_line,
            dry_run,
            ..
        } = cli.command
        else {
            panic!("expected Import");
        };
        assert_eq!(on_conflict, None);
        assert_eq!(key, None);
        assert_eq!(batch, None);
        assert_eq!(start_line, None);
        assert!(!dry_run);
    }

    #[test]
    fn parses_migrate_dry_run_flag() {
        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "--db",
            "d",
            "--admin-key",
            "k",
            "migrate",
            "mig.json",
            "--dry-run",
        ])
        .unwrap();
        let Command::Migrate { file, dry_run } = cli.command else {
            panic!("expected Migrate");
        };
        assert_eq!(file, PathBuf::from("mig.json"));
        assert!(dry_run);

        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "--db",
            "d",
            "--admin-key",
            "k",
            "migrate",
            "mig.json",
        ])
        .unwrap();
        let Command::Migrate { dry_run, .. } = cli.command else {
            panic!("expected Migrate variant");
        };
        assert!(
            !dry_run,
            "migrate without --dry-run should set dry_run=false"
        );
    }

    #[test]
    fn parses_workflows_subcommands() {
        // `workflows list` parses bare and with both filters.
        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "--db",
            "d",
            "--admin-key",
            "k",
            "workflows",
            "list",
        ])
        .unwrap();
        let Command::Workflows { command } = cli.command else {
            panic!("expected Workflows");
        };
        let WorkflowsCommand::List { status, limit } = command else {
            panic!("expected WorkflowsCommand::List");
        };
        assert_eq!(status, None);
        assert_eq!(limit, None);

        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "--db",
            "d",
            "--admin-key",
            "k",
            "workflows",
            "list",
            "--status",
            "running",
            "--limit",
            "25",
        ])
        .unwrap();
        let Command::Workflows { command } = cli.command else {
            panic!("expected Workflows");
        };
        let WorkflowsCommand::List { status, limit } = command else {
            panic!("expected WorkflowsCommand::List");
        };
        assert_eq!(status.as_deref(), Some("running"));
        assert_eq!(limit, Some(25));

        // `workflows get --id`.
        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "--db",
            "d",
            "--admin-key",
            "k",
            "workflows",
            "get",
            "--id",
            "run1",
        ])
        .unwrap();
        let Command::Workflows { command } = cli.command else {
            panic!("expected Workflows");
        };
        let WorkflowsCommand::Get { id } = command else {
            panic!("expected WorkflowsCommand::Get");
        };
        assert_eq!(id, "run1");

        // `workflows start --file` parses a bare path and an `@`-prefixed one.
        for arg in ["spec.json", "@spec.json"] {
            let cli = Cli::try_parse_from([
                "rtdb",
                "--url",
                "http://x",
                "--db",
                "d",
                "--admin-key",
                "k",
                "workflows",
                "start",
                "--file",
                arg,
            ])
            .unwrap();
            let Command::Workflows { command } = cli.command else {
                panic!("expected Workflows");
            };
            let WorkflowsCommand::Start { file } = command else {
                panic!("expected WorkflowsCommand::Start");
            };
            assert_eq!(file, arg);
        }

        // `workflows cancel --id`.
        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "--db",
            "d",
            "--admin-key",
            "k",
            "workflows",
            "cancel",
            "--id",
            "run1",
        ])
        .unwrap();
        let Command::Workflows { command } = cli.command else {
            panic!("expected Workflows");
        };
        let WorkflowsCommand::Cancel { id } = command else {
            panic!("expected WorkflowsCommand::Cancel");
        };
        assert_eq!(id, "run1");

        // `workflows signal --id --name [--payload-json]`.
        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "--db",
            "d",
            "--admin-key",
            "k",
            "workflows",
            "signal",
            "--id",
            "run1",
            "--name",
            "approve",
            "--payload-json",
            r#"{"approvedBy":"u1"}"#,
        ])
        .unwrap();
        let Command::Workflows { command } = cli.command else {
            panic!("expected Workflows");
        };
        let WorkflowsCommand::Signal {
            id,
            name,
            payload_json,
        } = command
        else {
            panic!("expected WorkflowsCommand::Signal");
        };
        assert_eq!(id, "run1");
        assert_eq!(name, "approve");
        assert_eq!(payload_json.as_deref(), Some(r#"{"approvedBy":"u1"}"#));

        // payload is optional.
        let cli = Cli::try_parse_from([
            "rtdb",
            "--url",
            "http://x",
            "--db",
            "d",
            "--admin-key",
            "k",
            "workflows",
            "signal",
            "--id",
            "run1",
            "--name",
            "approve",
        ])
        .unwrap();
        let Command::Workflows { command } = cli.command else {
            panic!("expected Workflows");
        };
        let WorkflowsCommand::Signal {
            id,
            name,
            payload_json,
        } = command
        else {
            panic!("expected WorkflowsCommand::Signal");
        };
        assert_eq!(id, "run1");
        assert_eq!(name, "approve");
        assert_eq!(payload_json, None);
    }

    #[test]
    fn env_vars_supply_credentials_when_flags_absent() {
        // clap only consults these env vars when the matching flag is absent
        // from argv, so a test that passes every flag explicitly is unaffected.
        // A test that asserts on an ABSENT global flag is not: libtest runs
        // tests on parallel threads (it is not single-threaded by default), and
        // `set_var` is process-wide, so these are visible to whatever runs
        // alongside. Assert on the flags you passed, not on the ones you did
        // not. They are removed below to narrow, not close, that window.
        // SAFETY: no other test in this module reads these vars.
        unsafe {
            std::env::set_var("RTDB_URL", "http://env");
            std::env::set_var("RTDB_ADMIN_KEY", "env-admin");
            std::env::set_var("RTDB_DB", "envdb");
            std::env::set_var("RTDB_TOKEN", "env-tok");
        }
        let cli = Cli::try_parse_from(["rtdb", "list-dbs"]).unwrap();
        assert_eq!(cli.url, "http://env");
        assert_eq!(cli.admin_key.as_deref(), Some("env-admin"));
        assert_eq!(cli.db.as_deref(), Some("envdb"));
        assert_eq!(cli.token.as_deref(), Some("env-tok"));
        // SAFETY: same single-threaded test, cleanup only.
        unsafe {
            std::env::remove_var("RTDB_URL");
            std::env::remove_var("RTDB_ADMIN_KEY");
            std::env::remove_var("RTDB_DB");
            std::env::remove_var("RTDB_TOKEN");
        }
    }
}
