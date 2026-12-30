//! Tasks extension (proposal 03, §5): one MCP task per *generation*.
//!
//! A generation is one enqueue's worth of work — the URLs queued, the
//! workers chewing through them, the ring draining. When the client declares
//! the tasks capability (`_meta.clientCapabilities.tasks` on the 2025 leg,
//! `extensions["io.modelcontextprotocol/tasks"]` on the 2026 leg), the
//! enqueue tools stop returning a bare report and return a **task handle**:
//! a stable `taskId` the client can poll (`tasks/get`), list (`tasks/list`),
//! cancel (`tasks/cancel`), resume (`tasks/update`, the proposal's
//! extension-superset action), and read once terminal (`tasks/result`).
//!
//! Lifecycle mapping (§5.2) — the generation's state machine, read by the
//! monitor task on a 250 ms tick:
//!
//! ```text
//! working         generation running (gen_state == GEN_RUNNING, work left)
//! input_required  paused in place — tripwire fired or manual pause; the
//!                 client resumes (tasks/update resume) or cancels
//! completed       generation drained (no work left, nothing more coming)
//! failed          fail_fast policy stopped it, or the generator died
//! cancelled       cancel_queue / tasks/cancel ended it
//! ```
//!
//! The monitor also bridges heartbeats into `statusMessage` (the last
//! heartbeat text rides along) and writes the terminal `result` payload —
//! what `tasks/result` returns as a `CallToolResult`-shaped frame.
//!
//! Wire shapes (verified against the installed SDK bundle):
//! * `task_handle_json` — the nested `Task` object (SDK 2025
//!   `CreateTaskResultSchema`: Result + `{task: TaskSchema}`).
//! * `task_wire_json` — flat Task fields merged into the result
//!   (SDK 2025 `tasks/get` result: Result merged flat with Task fields),
//!   plus `resultType`, `progress` (counter snapshot) and `statusMessages`.
//! * The enqueue handle emits **both** families: `resultType: "task"` +
//!   the nested `task` object, so a 2025-era client reading
//!   `result.task.taskId` and a 2026-era client reading the flat
//!   `resultType` both find what they expect.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

use crate::pipeline::{CounterSnapshot, Fetcher, Pipeline};
use crate::store::Store;

// ------------------------------------------------------------- constants

/// Task TTL: 24 h in ms. A generation outlives any sane orchestrator turn;
/// after a day the task row is stale and the client should re-enqueue.
pub const TASK_TTL_MS: i64 = 86_400_000;

/// `pollInterval` hint (ms) handed to the client: poll no tighter than 1 s.
pub const TASK_POLL_INTERVAL_MS: i64 = 1_000;

/// Monitor tick. Cheap: a few atomics + one SQLite write on change.
pub const MONITOR_TICK_MS: u64 = 250;

/// Generation states (`Pipeline::gen_state`).
pub const GEN_RUNNING: u8 = 0;
pub const GEN_PAUSED: u8 = 1;
pub const GEN_FAILED: u8 = 2;
pub const GEN_CANCELLED: u8 = 3;

// ---------------------------------------------------------------- status

/// The five task states (SDK `TaskSchema.status`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskStatus {
    Working,
    InputRequired,
    Completed,
    Failed,
    Cancelled,
}

impl TaskStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            TaskStatus::Working => "working",
            TaskStatus::InputRequired => "input_required",
            TaskStatus::Completed => "completed",
            TaskStatus::Failed => "failed",
            TaskStatus::Cancelled => "cancelled",
        }
    }

    pub fn from_db(s: &str) -> Option<Self> {
        match s {
            "working" => Some(TaskStatus::Working),
            "input_required" => Some(TaskStatus::InputRequired),
            "completed" => Some(TaskStatus::Completed),
            "failed" => Some(TaskStatus::Failed),
            "cancelled" => Some(TaskStatus::Cancelled),
            _ => None,
        }
    }

    pub fn is_terminal(self) -> bool {
        !matches!(self, TaskStatus::Working | TaskStatus::InputRequired)
    }
}

// ---------------------------------------------------------------- record

/// One task row (the `tasks` table). `counters_json` is the last
/// `CounterSnapshot` the monitor wrote; `result_json` is set once the task
/// reaches a terminal state and is what `tasks/result` serves.
#[derive(Debug, Clone)]
pub struct TaskRecord {
    pub task_id: String,
    pub queue_id: String,
    pub status: TaskStatus,
    pub status_msg: Option<String>,
    pub counters_json: String,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub ttl_ms: i64,
    pub result_json: Option<String>,
}

// ------------------------------------------------------------- task id

/// Mint a task id: `gen_` + 8 hex chars, collision-checked against the
/// store (a restart re-mints from fresh nanos; the counter breaks ties
/// within a process).
pub async fn mint_task_id(store: Option<&Arc<Store>>) -> String {
    static CTR: AtomicU32 = AtomicU32::new(0);
    let n = CTR.fetch_add(1, Ordering::Relaxed) as u64;
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let pid = std::process::id() as u64;
    let mut mix = (nanos ^ pid.rotate_left(7) ^ n.wrapping_mul(0x9E37_79B9_7F4A_7C15)) as u32;
    for attempt in 0..8u32 {
        let id = format!("gen_{mix:08x}");
        let free = match store {
            Some(s) => s.task_get(&id).await.ok().flatten().is_none(),
            None => true,
        };
        if free {
            return id;
        }
        mix = mix.wrapping_mul(0x9E37_79B9).rotate_left(13) ^ (attempt + 1);
    }
    format!("gen_{mix:08x}")
}

// -------------------------------------------------------------- iso8601

/// RFC 3339 / ISO 8601 UTC rendering of an epoch-ms timestamp
/// (`2026-12-30T07:05:58.123Z`) — hand-rolled so the tasks extension adds
/// no chrono/time dependency.
pub fn iso8601(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let millis = ms.rem_euclid(1000);
    let days = secs.div_euclid(86_400);
    let tod = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{:03}Z",
        tod / 3600,
        (tod % 3600) / 60,
        tod % 60,
        millis
    )
}

/// Howard Hinnant's `civil_from_days`: days since 1970-01-01 → (y, m, d).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32; // [1, 12]
    (if m <= 2 { y + 1 } else { y }, m, d)
}

// ------------------------------------------------------- state mapping

/// Generation state + counters → task status (§5.2). `in_flight` is
/// queued + running; `drain_done` means no generator will push more work.
pub fn map_status(gen_state: u8, in_flight: usize, drain_done: bool) -> TaskStatus {
    match gen_state {
        GEN_PAUSED => TaskStatus::InputRequired,
        GEN_FAILED => TaskStatus::Failed,
        GEN_CANCELLED => TaskStatus::Cancelled,
        _ => {
            if in_flight == 0 && drain_done {
                TaskStatus::Completed
            } else {
                TaskStatus::Working
            }
        }
    }
}

/// The `statusMessage` for a state: a human line, with the latest heartbeat
/// text riding along when there is one (the heartbeat bridge).
pub fn status_message(
    status: TaskStatus,
    paused_reason: Option<&str>,
    hb: Option<&str>,
    snap: &CounterSnapshot,
) -> String {
    let tail = hb.map(|h| format!(" · {h}")).unwrap_or_default();
    match status {
        TaskStatus::Working => {
            format!("working — {} queued, {} running{tail}", snap.queued, snap.running)
        }
        TaskStatus::InputRequired => {
            let reason = paused_reason.unwrap_or("paused");
            format!("{reason} — awaiting resume or cancel{tail}")
        }
        TaskStatus::Completed => format!(
            "drained — {} completed, {} errors",
            snap.completed, snap.errors
        ),
        TaskStatus::Failed => "failed — fail_fast policy or generator stop".to_string(),
        TaskStatus::Cancelled => format!(
            "cancelled — {} cancelled, {} completed",
            snap.cancelled, snap.completed
        ),
    }
}

/// The terminal `result` payload (what `tasks/result` serves as
/// `structuredContent`). Completed carries the final counters; failed
/// carries an error object; cancelled carries the cancel accounting.
pub fn build_result(status: TaskStatus, snap: &CounterSnapshot) -> Value {
    match status {
        TaskStatus::Completed => json!({
            "status": "completed",
            "note": "generation drained; full payloads live in SQLite — get_payload by job_id",
            "counters": snap,
        }),
        TaskStatus::Failed => json!({
            "status": "failed",
            "error": {
                "code": -32603,
                "message": "generation failed (fail_fast policy or generator stop)",
                "data": snap,
            },
        }),
        TaskStatus::Cancelled => json!({
            "status": "cancelled",
            "note": "generation cancelled (cancel_queue or tasks/cancel)",
            "counters": snap,
        }),
        _ => json!({ "status": status.as_str(), "counters": snap }),
    }
}

// ---------------------------------------------------------- wire shapes

/// The nested `Task` object — SDK 2025 `CreateTaskResultSchema`
/// (`Result` + `{task: TaskSchema}`).
pub fn task_handle_json(rec: &TaskRecord) -> Value {
    json!({
        "taskId": rec.task_id,
        "status": rec.status.as_str(),
        "ttl": rec.ttl_ms,
        "createdAt": iso8601(rec.created_at_ms),
        "lastUpdatedAt": iso8601(rec.updated_at_ms),
        "pollInterval": TASK_POLL_INTERVAL_MS,
        "statusMessage": rec.status_msg,
    })
}

/// Flat Task fields merged into the result — the `tasks/get` /
/// `tasks/list` wire shape (SDK 2025: Result merged flat with Task
/// fields), plus `resultType`, the live `progress` counters and the
/// recent `statusMessages` (heartbeat tail, newest last).
pub fn task_wire_json(rec: &TaskRecord, status_messages: &[String]) -> Value {
    let progress: Value =
        serde_json::from_str(&rec.counters_json).unwrap_or_else(|_| json!({}));
    json!({
        "resultType": "complete",
        "taskId": rec.task_id,
        "status": rec.status.as_str(),
        "ttl": rec.ttl_ms,
        "createdAt": iso8601(rec.created_at_ms),
        "lastUpdatedAt": iso8601(rec.updated_at_ms),
        "pollInterval": TASK_POLL_INTERVAL_MS,
        "statusMessage": rec.status_msg,
        "progress": progress,
        "statusMessages": status_messages,
    })
}

// -------------------------------------------------------------- monitor

/// Spawn the per-generation task monitor. Ticks every `MONITOR_TICK_MS`,
/// maps generation state → task status, bridges the latest heartbeat into
/// `statusMessage`, persists the counter snapshot, writes the terminal
/// result once, and exits. The row is written on change (plus once at the
/// terminal state), so an idle task costs a handful of atomics per tick.
pub fn spawn_task_monitor<F: Fetcher + 'static>(
    pipe: Arc<Pipeline<F>>,
    store: Arc<Store>,
    task_id: String,
) {
    tokio::spawn(async move {
        let mut last_status = TaskStatus::Working;
        let mut last_msg = String::new();
        loop {
            tokio::time::sleep(Duration::from_millis(MONITOR_TICK_MS)).await;
            let snap = pipe.counter_snapshot();
            let status = map_status(pipe.gen_state(), snap.queued + snap.running, pipe.drain_done());
            let hb = pipe.latest_heartbeat_text().await;
            let reason = pipe.paused_reason().await;
            let msg = status_message(status, reason.as_deref(), hb.as_deref(), &snap);
            let counters_json =
                serde_json::to_string(&snap).unwrap_or_else(|_| "{}".to_string());
            let changed = status != last_status || msg != last_msg;
            if changed || status.is_terminal() {
                let result = if status.is_terminal() {
                    Some(build_result(status, &snap).to_string())
                } else {
                    None
                };
                if let Err(e) = store
                    .task_update(
                        &task_id,
                        status.as_str(),
                        Some(&msg),
                        &counters_json,
                        result.as_deref(),
                    )
                    .await
                    {
                        crate::logln!("task monitor: update failed task={task_id}: {e}");
                        break;
                    }
                last_status = status;
                last_msg = msg;
            }
            if status.is_terminal() {
                break;
            }
        }
    });
}

// ---------------------------------------------------------------- tests

#[cfg(test)]
mod tests {
    use super::*;

    fn snap(queued: usize, running: usize, completed: usize, errors: usize) -> CounterSnapshot {
        CounterSnapshot {
            queued,
            running,
            buffered: 0,
            completed,
            cancelled: 0,
            errors,
            heartbeats_total: 0,
            live_workers: 0,
        }
    }

    #[test]
    fn iso8601_known_values() {
        assert_eq!(iso8601(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(iso8601(999), "1970-01-01T00:00:00.999Z");
        assert_eq!(iso8601(1000), "1970-01-01T00:00:01.000Z");
        // 2024-01-01T00:00:00Z — leap-year boundary, day 19723.
        assert_eq!(iso8601(1_704_067_200_000), "2024-01-01T00:00:00.000Z");
        // 2024-02-29T12:34:56.789Z — leap day, mid-day.
        assert_eq!(iso8601(1_709_210_096_789), "2024-02-29T12:34:56.789Z");
        // 2026-12-30T06:45:58.123Z — the proposal's example era.
        assert_eq!(iso8601(1_798_613_158_123), "2026-12-30T06:45:58.123Z");
    }

    #[test]
    fn iso8601_roundtrip_format() {
        let s = iso8601(1_767_089_693_456);
        assert_eq!(s.len(), 24, "RFC 3339 ms form is 24 chars: {s}");
        assert!(s.ends_with('Z'));
        assert_eq!(&s[4..5], "-");
        assert_eq!(&s[10..11], "T");
    }

    #[test]
    fn map_status_matrix() {
        // Running with work left → working.
        assert_eq!(map_status(GEN_RUNNING, 3, true), TaskStatus::Working);
        // Running, nothing left, drain done → completed.
        assert_eq!(map_status(GEN_RUNNING, 0, true), TaskStatus::Completed);
        // Running, nothing left, generator may still push → working.
        assert_eq!(map_status(GEN_RUNNING, 0, false), TaskStatus::Working);
        // Paused → input_required regardless of counters.
        assert_eq!(map_status(GEN_PAUSED, 5, true), TaskStatus::InputRequired);
        assert_eq!(map_status(GEN_PAUSED, 0, true), TaskStatus::InputRequired);
        // Terminal gen states win over counters.
        assert_eq!(map_status(GEN_FAILED, 0, true), TaskStatus::Failed);
        assert_eq!(map_status(GEN_FAILED, 2, true), TaskStatus::Failed);
        assert_eq!(map_status(GEN_CANCELLED, 0, true), TaskStatus::Cancelled);
    }

    #[test]
    fn status_message_bridges_heartbeats() {
        let s = snap(1, 1, 0, 0);
        let msg = status_message(TaskStatus::Working, None, Some("task#3 started http://x"), &s);
        assert!(msg.starts_with("working — 1 queued, 1 running"));
        assert!(msg.ends_with("· task#3 started http://x"));
        let msg = status_message(TaskStatus::InputRequired, Some("tripwire: 3 errors ≥ 3"), None, &s);
        assert_eq!(msg, "tripwire: 3 errors ≥ 3 — awaiting resume or cancel");
        let msg = status_message(TaskStatus::Completed, None, None, &snap(0, 0, 7, 1));
        assert_eq!(msg, "drained — 7 completed, 1 errors");
    }

    #[test]
    fn build_result_shapes() {
        let s = snap(0, 0, 4, 1);
        let c = build_result(TaskStatus::Completed, &s);
        assert_eq!(c["status"], "completed");
        assert_eq!(c["counters"]["completed"], 4);
        let f = build_result(TaskStatus::Failed, &s);
        assert_eq!(f["error"]["code"], -32603);
        let x = build_result(TaskStatus::Cancelled, &s);
        assert_eq!(x["status"], "cancelled");
    }

    #[test]
    fn task_wire_shape() {
        let rec = TaskRecord {
            task_id: "gen_deadbeef".into(),
            queue_id: "default".into(),
            status: TaskStatus::Working,
            status_msg: Some("working".into()),
            counters_json: r#"{"queued":2,"running":1}"#.into(),
            created_at_ms: 1_704_067_200_000,
            updated_at_ms: 1_704_067_201_000,
            ttl_ms: TASK_TTL_MS,
            result_json: None,
        };
        let h = task_handle_json(&rec);
        assert_eq!(h["taskId"], "gen_deadbeef");
        assert_eq!(h["status"], "working");
        assert_eq!(h["ttl"], 86_400_000);
        assert_eq!(h["createdAt"], "2024-01-01T00:00:00.000Z");
        assert_eq!(h["pollInterval"], 1000);

        let w = task_wire_json(&rec, &["task#1 started".to_string()]);
        assert_eq!(w["resultType"], "complete");
        assert_eq!(w["taskId"], "gen_deadbeef");
        assert_eq!(w["progress"]["queued"], 2);
        assert_eq!(w["statusMessages"][0], "task#1 started");
    }

    #[test]
    fn task_status_terminal() {
        assert!(!TaskStatus::Working.is_terminal());
        assert!(!TaskStatus::InputRequired.is_terminal());
        assert!(TaskStatus::Completed.is_terminal());
        assert!(TaskStatus::Failed.is_terminal());
        assert!(TaskStatus::Cancelled.is_terminal());
        assert_eq!(TaskStatus::from_db("input_required"), Some(TaskStatus::InputRequired));
        assert_eq!(TaskStatus::from_db("bogus"), None);
    }
}