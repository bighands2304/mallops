//! SQLite lineage sink (`lineage-sqlite`, ADR-0006): every event is one row of `events`.
//!
//! Events are kept in arrival order (`ORDER BY id`), which is not timestamp order when nodes
//! run in parallel. The schema is versioned with `PRAGMA user_version` (currently 1) and exposes
//! the views `runs` and `artifacts`. WAL is not supported on network filesystems (NFS/SMB).

use std::fmt;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mallops_core::{BoxFuture, Error, LineageEvent, LineageSink};
use rusqlite::Connection;

const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

const SCHEMA_V1: &str = "
CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY, run TEXT NOT NULL, event TEXT NOT NULL, body TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS events_run ON events(run, event);
CREATE VIEW IF NOT EXISTS runs AS SELECT run,
  max(CASE WHEN event='run_started'  THEN json_extract(body,'$.timestamp') END) AS started_at,
  max(CASE WHEN event='run_finished' THEN json_extract(body,'$.timestamp') END) AS finished_at,
  max(CASE WHEN event='run_finished' THEN json_extract(body,'$.status') END)    AS status,
  max(CASE WHEN event='run_started'  THEN json_extract(body,'$.pipeline_hash') END) AS pipeline_hash,
  max(CASE WHEN event='run_started'  THEN json_extract(body,'$.git_commit') END) AS git_commit
  FROM events GROUP BY run;
CREATE VIEW IF NOT EXISTS artifacts AS SELECT run, json_extract(body,'$.node') AS node,
  json_extract(body,'$.artifact') AS artifact FROM events WHERE event='artifact_produced';
PRAGMA user_version=1;
";

/// Lineage sink writing one `events` row per event into a SQLite database (WAL mode).
///
/// Several sinks (and processes) may open the same file concurrently.
pub struct SqliteSink {
    conn: Arc<Mutex<Connection>>,
}

impl fmt::Debug for SqliteSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqliteSink").finish_non_exhaustive()
    }
}

fn db_err(e: rusqlite::Error) -> Error {
    Error::Runtime(format!("lineage db: {e}"))
}

impl SqliteSink {
    /// Opens (creating it when missing) the database at `path` and migrates it to schema v1.
    /// The parent directory must exist.
    ///
    /// # Errors
    ///
    /// [`Error::Runtime`] when the database cannot be opened or initialized;
    /// [`Error::Config`] when its schema version is not 1.
    pub fn open(path: &Path) -> Result<Self, Error> {
        // SQLite does not call the busy handler for every contention of the journal-mode switch
        // (and of the transaction right after it), so a parallel first open can fail at once with
        // SQLITE_BUSY: retry the whole sequence within one 5 s budget.
        let deadline = Instant::now() + BUSY_TIMEOUT;
        loop {
            match Self::try_open(path, deadline.saturating_duration_since(Instant::now())) {
                Ok(conn) => {
                    return Ok(Self {
                        conn: Arc::new(Mutex::new(conn)),
                    });
                }
                Err((true, _)) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err((_, e)) => return Err(e),
            }
        }
    }

    /// One open attempt; the error carries whether it is a busy/locked contention worth retrying.
    fn try_open(path: &Path, busy: Duration) -> Result<Connection, (bool, Error)> {
        let conn = Connection::open(path).map_err(fail)?;
        conn.busy_timeout(busy).map_err(fail)?;
        conn.query_row("PRAGMA journal_mode=WAL", [], |_| Ok(()))
            .map_err(fail)?;
        conn.execute_batch("BEGIN IMMEDIATE").map_err(fail)?;
        match Self::init_schema(&conn) {
            Ok(()) => conn.execute_batch("COMMIT").map_err(fail)?,
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                return Err(e);
            }
        }
        Ok(conn)
    }

    fn init_schema(conn: &Connection) -> Result<(), (bool, Error)> {
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .map_err(fail)?;
        match version {
            0 => conn.execute_batch(SCHEMA_V1).map_err(fail),
            1 => Ok(()),
            v => Err((
                false,
                Error::Config(format!(
                    "lineage db schema v{v} is not supported (expected v1)"
                )),
            )),
        }
    }
}

/// Maps a SQLite error to `(retryable, error)`: busy/locked contention is worth retrying.
fn fail(e: rusqlite::Error) -> (bool, Error) {
    let busy = matches!(
        e.sqlite_error_code(),
        Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
    );
    (busy, db_err(e))
}

#[derive(serde::Deserialize)]
struct EventHeader<'a> {
    run: &'a str,
    event: &'a str,
}

impl LineageSink for SqliteSink {
    fn record<'a>(&'a self, event: &'a LineageEvent) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            let body = serde_json::to_string(event)
                .map_err(|e| Error::Runtime(format!("cannot serialize lineage event: {e}")))?;
            let EventHeader { run, event: kind } = serde_json::from_str(&body)
                .map_err(|e| Error::Runtime(format!("malformed lineage event: {e}")))?;
            let (run, kind) = (run.to_owned(), kind.to_owned());
            let conn = Arc::clone(&self.conn);
            tokio::task::spawn_blocking(move || {
                let conn = conn
                    .lock()
                    .map_err(|_| Error::Runtime("lineage db mutex poisoned".into()))?;
                conn.execute(
                    "INSERT INTO events(run, event, body) VALUES (?1, ?2, ?3)",
                    (&run, &kind, &body),
                )
                .map(|_| ())
                .map_err(db_err)
            })
            .await
            .map_err(|e| Error::Runtime(format!("lineage db task failed: {e}")))?
        })
    }
}
