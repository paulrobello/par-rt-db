//! Teardown for tests that create physical Postgres databases. Compiled into
//! test builds only.

use std::cell::RefCell;
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

/// How long a thread waits at exit, so an unreachable Postgres cannot hang a
/// test.
const DROP_WAIT: Duration = Duration::from_secs(30);

thread_local! {
    static PENDING: Pending = const { Pending(RefCell::new(Vec::new())) };
}

/// Drops started on this thread, awaited when it exits.
struct Pending(RefCell<Vec<Receiver<()>>>);

impl Drop for Pending {
    fn drop(&mut self) {
        let deadline = Instant::now() + DROP_WAIT;
        for finished in self.0.get_mut().drain(..) {
            let left = deadline.saturating_duration_since(Instant::now());
            if finished.recv_timeout(left).is_err() {
                eprintln!("test database cleanup: unfinished after {DROP_WAIT:?}");
            }
        }
    }
}

/// Drops the databases a test created when it goes out of scope, on pass and on
/// panic.
///
/// The wait is at thread exit, not in `drop`: blocking there freezes the test's
/// runtime, and `DROP DATABASE` then stalls on any of its half-served
/// connections. It cannot be skipped either, because nextest ends the process
/// as soon as the test returns.
pub struct TestDatabases {
    maintenance_url: String,
    names: Vec<String>,
}

impl TestDatabases {
    #[must_use]
    pub fn new(maintenance_url: &str) -> Self {
        Self {
            maintenance_url: maintenance_url.to_string(),
            names: Vec::new(),
        }
    }

    /// Only for a database this test created.
    pub fn track(&mut self, name: &str) {
        self.names.push(name.to_string());
    }
}

impl Drop for TestDatabases {
    fn drop(&mut self) {
        let url = std::mem::take(&mut self.maintenance_url);
        let names = std::mem::take(&mut self.names);
        let (done, finished) = mpsc::channel();
        // A second runtime: `Drop` cannot await on the test's own.
        std::thread::spawn(move || {
            drop_all(&url, &names);
            let _ = done.send(());
        });
        PENDING.with(|pending| pending.0.borrow_mut().push(finished));
    }
}

fn drop_all(url: &str, names: &[String]) {
    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("test database cleanup: runtime build failed: {e}");
            return;
        }
    };
    runtime.block_on(async {
        let pool = match sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(url)
            .await
        {
            Ok(pool) => pool,
            Err(e) => {
                eprintln!("test database cleanup: connect failed, {names:?} leaked: {e}");
                return;
            }
        };
        for name in names {
            if !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                eprintln!("test database cleanup: refusing the name {name:?}");
                continue;
            }
            if let Err(e) = sqlx::query(sqlx::AssertSqlSafe(format!(
                "DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)"
            )))
            .execute(&pool)
            .await
            {
                eprintln!("test database cleanup: drop {name} failed: {e}");
            }
        }
        pool.close().await;
    });
}
