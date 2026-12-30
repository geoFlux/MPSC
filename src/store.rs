//! SQLite offload (spec 01, Constraint 2): full payloads leave the ring
//! buffer and live here; the orchestrator gets compact digests through the
//! channel and pulls full text on demand with `get_payload`.

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use rusqlite::Connection;
use serde::Serialize;

use crate::tasks::{TaskRecord, TaskStatus};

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
    /// §6.2: the enqueue that carried this job (`queue_id` param), NULL
    /// when unset. Added by the 0.2.x migration — old rows read NULL.
    pub queue_id: Option<String>,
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
            CREATE TABLE IF NOT EXISTS tasks (
                task_id       TEXT    PRIMARY KEY,
                queue_id      TEXT    NOT NULL DEFAULT 'default',
                status        TEXT    NOT NULL,
                status_msg    TEXT,
                counters      TEXT    NOT NULL,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                ttl_ms        INTEGER NOT NULL,
                result        TEXT
            );
            "#,
        )?;
        // §6.2 migration: `payloads.queue_id` (nullable) — a 0.1.0 db
        // lacks the column; ALTER it in place. PRAGMA-guarded so re-open
        // is a no-op.
        let has_queue_id: bool = {
            let mut stmt = conn.prepare("PRAGMA table_info(payloads)")?;
            let cols = stmt.query_map([], |row| row.get::<_, String>(1))?;
            cols.filter_map(|r| r.ok()).any(|c| c == "queue_id")
        };
        if !has_queue_id {
            conn.execute("ALTER TABLE payloads ADD COLUMN queue_id TEXT", [])?;
        }
        Ok(Arc::new(Self {
            conn: Mutex::new(conn),
            put_fail_at: AtomicUsize::new(0),
            put_seq: AtomicUsize::new(0),
            put_fail_always: AtomicBool::new(false),
        }))
    }

    /// Store one payload. The execute runs on a **blocking thread** (steal
    /// #2 — rusqlite is synchronous; a tokio async Mutex around it parks the
    /// reactor for the whole write). The connection stays pooled; only the
    /// call moves. Fault injection stays reactor-side (atomics, no spawn
    /// needed to fail) so the test seam is unchanged.
    pub async fn put(self: &Arc<Self>, p: StoredPayload) -> rusqlite::Result<()> {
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
        let store = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let conn = store.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.execute(
                r#"INSERT OR REPLACE INTO payloads
                   (job_id, url, status, http_status, bytes, fetched_at_ms, elapsed_ms, task_prompt, text, queue_id)
                   VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)"#,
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
                    p.queue_id,
                ],
            )?;
            Ok(())
        })
        .await
        .unwrap_or_else(|e| Err(join_err("store put", e)))
    }

    pub async fn get(self: &Arc<Self>, job_id: i64) -> rusqlite::Result<Option<StoredPayload>> {
        let store = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let conn = store.conn.lock().unwrap_or_else(|e| e.into_inner());
            let mut stmt = conn.prepare(
                r#"SELECT job_id, url, status, http_status, bytes, fetched_at_ms, elapsed_ms, task_prompt, text, queue_id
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
                    queue_id: row.get(9)?,
                })
            })?;
            match rows.next() {
                Some(Ok(p)) => Ok(Some(p)),
                Some(Err(e)) => Err(e),
                None => Ok(None),
            }
        })
        .await
        .unwrap_or_else(|e| Err(join_err("store get", e)))
    }

    /// Arm the `put` fault injection (test seam). `at` is the 1-based
    /// attempt number that fails; `always` extends the failure to every
    /// attempt from `at` onward. `at == 0` disarms.
    pub fn set_put_fail_at(&self, at: usize, always: bool) {
        self.put_seq.store(0, Ordering::SeqCst);
        self.put_fail_always.store(always, Ordering::SeqCst);
        self.put_fail_at.store(at, Ordering::SeqCst);
    }

    // ------------------------------------------------------------------
    // §6.2: job-id seed source
    // ------------------------------------------------------------------

    /// Highest job_id persisted — `None` on an empty table. main.rs seeds
    /// `next_id` with `max + 1` on restart so a re-enqueue never mints
    /// duplicate ids (proposal §6.2); `None` seeds 0 (historical first id).
    pub async fn max_job_id(self: &Arc<Self>) -> rusqlite::Result<Option<i64>> {
        let store = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let conn = store.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.query_row("SELECT MAX(job_id) FROM payloads", [], |row| row.get(0))
        })
        .await
        .unwrap_or_else(|e| Err(join_err("store max_job_id", e)))
    }

    // ------------------------------------------------------------------
    // tasks table (§5) — one row per generation
    // ------------------------------------------------------------------

    pub async fn task_put(self: &Arc<Self>, rec: &TaskRecord) -> rusqlite::Result<()> {
        let store = Arc::clone(self);
        let r = rec.clone();
        tokio::task::spawn_blocking(move || {
            let conn = store.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.execute(
                r#"INSERT OR REPLACE INTO tasks
                   (task_id, queue_id, status, status_msg, counters, created_at_ms, updated_at_ms, ttl_ms, result)
                   VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)"#,
                rusqlite::params![
                    r.task_id,
                    r.queue_id,
                    r.status.as_str(),
                    r.status_msg,
                    r.counters_json,
                    r.created_at_ms,
                    r.updated_at_ms,
                    r.ttl_ms,
                    r.result_json,
                ],
            )?;
            Ok(())
        })
        .await
        .unwrap_or_else(|e| Err(join_err("store task_put", e)))
    }

    pub async fn task_get(
        self: &Arc<Self>,
        task_id: &str,
    ) -> rusqlite::Result<Option<TaskRecord>> {
        let store = Arc::clone(self);
        let id = task_id.to_string();
        tokio::task::spawn_blocking(move || {
            let conn = store.conn.lock().unwrap_or_else(|e| e.into_inner());
            let mut stmt = conn.prepare(
                r#"SELECT task_id, queue_id, status, status_msg, counters, created_at_ms,
                          updated_at_ms, ttl_ms, result
                   FROM tasks WHERE task_id = ?1"#,
            )?;
            let mut rows = stmt.query_map(rusqlite::params![id], map_task_row)?;
            match rows.next() {
                Some(r) => Ok(Some(r?)),
                None => Ok(None),
            }
        })
        .await
        .unwrap_or_else(|e| Err(join_err("store task_get", e)))
    }

    pub async fn task_list(self: &Arc<Self>) -> rusqlite::Result<Vec<TaskRecord>> {
        let store = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let conn = store.conn.lock().unwrap_or_else(|e| e.into_inner());
            let mut stmt = conn.prepare(
                r#"SELECT task_id, queue_id, status, status_msg, counters, created_at_ms,
                          updated_at_ms, ttl_ms, result
                   FROM tasks ORDER BY created_at_ms ASC"#,
            )?;
            let rows = stmt.query_map([], map_task_row)?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r?);
            }
            Ok(out)
        })
        .await
        .unwrap_or_else(|e| Err(join_err("store task_list", e)))
    }

    /// The monitor's write path: status, status_msg and counters always
    /// refresh; `result` only overwrites when supplied (COALESCE keeps the
    /// prior value, so non-terminal ticks pass None).
    pub async fn task_update(
        self: &Arc<Self>,
        task_id: &str,
        status: &str,
        status_msg: Option<&str>,
        counters: &str,
        result: Option<&str>,
    ) -> rusqlite::Result<()> {
        let store = Arc::clone(self);
        let id = task_id.to_string();
        let status = status.to_string();
        let msg = status_msg.map(String::from);
        let counters = counters.to_string();
        let result = result.map(String::from);
        tokio::task::spawn_blocking(move || {
            let conn = store.conn.lock().unwrap_or_else(|e| e.into_inner());
            conn.execute(
                r#"UPDATE tasks
                   SET status = ?2, status_msg = ?3, counters = ?4,
                       result = COALESCE(?5, result), updated_at_ms = ?6
                   WHERE task_id = ?1"#,
                rusqlite::params![id, status, msg, counters, result, crate::pipeline::now_ms()],
            )?;
            Ok(())
        })
        .await
        .unwrap_or_else(|e| Err(join_err("store task_update", e)))
    }

    /// §5.3 startup recovery: a task the monitor was driving when the
    /// process died never reaches a terminal state by itself — mark every
    /// non-terminal row failed with the interrupted reason. Returns the
    /// row count (main.rs logs when > 0).
    pub async fn mark_interrupted(self: &Arc<Self>) -> rusqlite::Result<i64> {
        let store = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let conn = store.conn.lock().unwrap_or_else(|e| e.into_inner());
            let n = conn.execute(
                r#"UPDATE tasks
                   SET status = 'failed',
                       status_msg = 'interrupted: server restarted',
                       updated_at_ms = ?1
                   WHERE status IN ('working', 'input_required')"#,
                rusqlite::params![crate::pipeline::now_ms()],
            )?;
            Ok(n as i64)
        })
        .await
        .unwrap_or_else(|e| Err(join_err("store mark_interrupted", e)))
    }
}

/// Row mapper shared by `task_get` / `task_list`.
fn map_task_row(row: &rusqlite::Row) -> rusqlite::Result<TaskRecord> {
    Ok(TaskRecord {
        task_id: row.get(0)?,
        queue_id: row.get(1)?,
        status: TaskStatus::from_db(&row.get::<_, String>(2)?).unwrap_or(TaskStatus::Failed),
        status_msg: row.get(3)?,
        counters_json: row.get(4)?,
        created_at_ms: row.get(5)?,
        updated_at_ms: row.get(6)?,
        ttl_ms: row.get(7)?,
        result_json: row.get(8)?,
    })
}

/// A `spawn_blocking` join failure folded into the rusqlite error surface
/// (the blocking task panicking, or the runtime shutting down mid-call).
fn join_err(what: &str, e: tokio::task::JoinError) -> rusqlite::Error {
    rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error {
            code: rusqlite::ffi::ErrorCode::SystemIoFailure,
            extended_code: 0,
        },
        Some(format!("{what} join: {e}")),
    )
}