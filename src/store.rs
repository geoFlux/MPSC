//! SQLite offload (spec 01, Constraint 2): full payloads leave the ring
//! buffer and live here; the orchestrator gets compact digests through the
//! channel and pulls full text on demand with `get_payload`.

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use rusqlite::Connection;
use serde::Serialize;
use tokio::sync::Mutex;

#[derive(Debug, Clone, Serialize)]
pub struct StoredPayload {
    pub job_id: i64,
    pub url: String,
    pub status: &'static str,
    pub http_status: Option<i64>,
    pub bytes: i64,
    pub fetched_at_ms: i64,
    pub elapsed_ms: i64,
    pub task_prompt: Option<String>,
    pub text: String,
}

pub struct Store {
    conn: Mutex<Connection>,
    /// Test seam (SQLite-style fault injection, cf. `sqlite3_config`
    /// malloc substitution): when `put_fail_at` > 0, `put` fails at the
    /// Nth attempt (`put_fail_always == false`) or from the Nth attempt
    /// onward (`true`). 0 = disabled. Production never sets these.
    put_fail_at: AtomicUsize,
    put_seq: AtomicUsize,
    put_fail_always: AtomicBool,
}

impl Store {
    pub fn open(path: &Path) -> anyhow::Result<Arc<Self>> {
        let conn = Connection::open(path)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS payloads (
                job_id       INTEGER PRIMARY KEY,
                url          TEXT    NOT NULL,
                status       TEXT    NOT NULL,
                http_status  INTEGER,
                bytes        INTEGER,
                fetched_at_ms INTEGER NOT NULL,
                elapsed_ms   INTEGER NOT NULL,
                task_prompt  TEXT,
                text         TEXT    NOT NULL
            );
            "#,
        )?;
        Ok(Arc::new(Self {
            conn: Mutex::new(conn),
            put_fail_at: AtomicUsize::new(0),
            put_seq: AtomicUsize::new(0),
            put_fail_always: AtomicBool::new(false),
        }))
    }

    pub async fn put(&self, p: &StoredPayload) -> rusqlite::Result<()> {
        // Fault injection (test seam): see `set_put_fail_at`.
        let at = self.put_fail_at.load(Ordering::SeqCst);
        if at > 0 {
            let seq = self.put_seq.fetch_add(1, Ordering::SeqCst) + 1;
            let should_fail = if self.put_fail_always.load(Ordering::SeqCst) {
                seq >= at
            } else {
                seq == at
            };
            if should_fail {
                return Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error {
                        code: rusqlite::ffi::ErrorCode::SystemIoFailure, // SQLITE_IOERR
                        extended_code: 0,
                    },
                    Some("injected: put failure".to_string()),
                ));
            }
        }
        let conn = self.conn.lock().await;
        conn.execute(
            r#"INSERT OR REPLACE INTO payloads
               (job_id, url, status, http_status, bytes, fetched_at_ms, elapsed_ms, task_prompt, text)
               VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)"#,
            rusqlite::params![
                p.job_id,
                p.url,
                p.status,
                p.http_status,
                p.bytes,
                p.fetched_at_ms,
                p.elapsed_ms,
                p.task_prompt,
                p.text,
            ],
        )?;
        Ok(())
    }

    pub async fn get(&self, job_id: i64) -> rusqlite::Result<Option<StoredPayload>> {
        let conn = self.conn.lock().await;
        let mut stmt = conn.prepare(
            r#"SELECT job_id, url, status, http_status, bytes, fetched_at_ms, elapsed_ms, task_prompt, text
               FROM payloads WHERE job_id = ?1"#,
        )?;
        let mut rows = stmt.query_map(rusqlite::params![job_id], |row| {
            Ok(StoredPayload {
                job_id: row.get(0)?,
                url: row.get(1)?,
                status: match row.get::<_, String>(2)?.as_str() {
                    "ok" => "ok",
                    "http" => "http",
                    _ => "error",
                },
                http_status: row.get(3)?,
                bytes: row.get(4)?,
                fetched_at_ms: row.get(5)?,
                elapsed_ms: row.get(6)?,
                task_prompt: row.get(7)?,
                text: row.get(8)?,
            })
        })?;
        match rows.next() {
            Some(Ok(p)) => Ok(Some(p)),
            Some(Err(e)) => Err(e),
            None => Ok(None),
        }
    }

    /// Arm the `put` fault injection (test seam). `at` is the 1-based
    /// attempt number that fails; `always` extends the failure to every
    /// attempt from `at` onward. `at == 0` disarms.
    pub fn set_put_fail_at(&self, at: usize, always: bool) {
        self.put_seq.store(0, Ordering::SeqCst);
        self.put_fail_always.store(always, Ordering::SeqCst);
        self.put_fail_at.store(at, Ordering::SeqCst);
    }
}