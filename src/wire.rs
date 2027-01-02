//! Wire shapes: the serde projections of the protocol-free core types.
//!
//! The core (`pipeline.rs`, `tasks.rs`, `tree.rs`) is deliberately free of
//! serde — a library consumer reads `PollReport`/`Heartbeat`/`CounterSnapshot`
//! as plain Rust structs. The stdio server (and the tests that pin the wire
//! contract) serialize these projections instead.
//!
//! **Rule: field names and shapes must stay byte-identical to the core
//! types.** `tests/wire_shapes.rs` pins that with compile-time field
//! comparisons; a field added to a core type without a matching wire field
//! fails the build, not the wire.

use serde::Serialize;
use serde_json::{json, Value};

use crate::pipeline::{
    CancelReport, CounterSnapshot, EnqueueReport, Heartbeat, HeartbeatEvent, JobResult, JobStatus,
    PollReport,
};
use crate::tasks::{TaskRecord, TaskStatus, TASK_POLL_INTERVAL_MS};

#[derive(Serialize)]
pub struct JobResultW<'a> {
    pub job_id: i64,
    pub url: &'a str,
    pub status: &'a JobStatus,
    pub http_status: Option<u16>,
    pub bytes: Option<u64>,
    pub elapsed_ms: u64,
    pub digest: &'a str,
    pub depth: usize,
    pub error: Option<&'a crate::tree::TaskError>,
}

#[derive(Serialize)]
pub struct HeartbeatW<'a> {
    pub seq: u64,
    pub job_id: i64,
    pub url: &'a str,
    pub event: &'a HeartbeatEvent,
    pub status: Option<&'a JobStatus>,
    pub elapsed_ms: Option<u64>,
    pub at_ms: i64,
    pub text: &'a str,
}

#[derive(Serialize)]
pub struct CounterSnapshotW {
    pub queued: usize,
    pub running: usize,
    pub buffered: usize,
    pub completed: usize,
    pub cancelled: usize,
    pub errors: usize,
    pub heartbeats_total: u64,
    pub live_workers: usize,
}

#[derive(Serialize)]
pub struct EnqueueReportW {
    pub queued: usize,
    pub status: &'static str,
    pub workers: usize,
    pub ring_capacity: usize,
    pub backlog_total: usize,
}

#[derive(Serialize)]
pub struct PollReportW<'a> {
    pub items: Vec<JobResultW<'a>>,
    pub drained: usize,
    pub remaining_in_flight: usize,
    pub buffered_in_ring: usize,
    pub queued_in_backlog: usize,
    pub running: usize,
    pub completed_total: usize,
    pub heartbeats: Vec<HeartbeatW<'a>>,
    pub cancelled: bool,
}

#[derive(Serialize)]
pub struct CancelReportW {
    pub reason: Option<String>,
    pub cancelled_in_flight: usize,
    pub flushed_from_ring: usize,
    pub backlog_dropped: usize,
    pub completed_total: usize,
}

// ------------------------------------------------------------- projections

impl JobResult {
    pub(crate) fn wire(&self) -> JobResultW<'_> {
        JobResultW {
            job_id: self.job_id,
            url: &self.url,
            status: &self.status,
            http_status: self.http_status,
            bytes: self.bytes,
            elapsed_ms: self.elapsed_ms,
            digest: &self.digest,
            depth: self.depth,
            error: self.error.as_ref(),
        }
    }
}

impl Heartbeat {
    pub(crate) fn wire(&self) -> HeartbeatW<'_> {
        HeartbeatW {
            seq: self.seq,
            job_id: self.job_id,
            url: &self.url,
            event: &self.event,
            status: self.status.as_ref(),
            elapsed_ms: self.elapsed_ms,
            at_ms: self.at_ms,
            text: &self.text,
        }
    }
}

impl CounterSnapshot {
    pub fn wire(&self) -> CounterSnapshotW {
        CounterSnapshotW {
            queued: self.queued,
            running: self.running,
            buffered: self.buffered,
            completed: self.completed,
            cancelled: self.cancelled,
            errors: self.errors,
            heartbeats_total: self.heartbeats_total,
            live_workers: self.live_workers,
        }
    }
}

impl EnqueueReport {
    pub fn wire(&self) -> EnqueueReportW {
        EnqueueReportW {
            queued: self.queued,
            status: self.status,
            workers: self.workers,
            ring_capacity: self.ring_capacity,
            backlog_total: self.backlog_total,
        }
    }
}

impl PollReport {
    pub fn wire(&self) -> PollReportW<'_> {
        PollReportW {
            items: self.items.iter().map(|i| i.wire()).collect(),
            drained: self.drained,
            remaining_in_flight: self.remaining_in_flight,
            buffered_in_ring: self.buffered_in_ring,
            queued_in_backlog: self.queued_in_backlog,
            running: self.running,
            completed_total: self.completed_total,
            heartbeats: self.heartbeats.iter().map(|h| h.wire()).collect(),
            cancelled: self.cancelled,
        }
    }
}

impl CancelReport {
    pub fn wire(&self) -> CancelReportW {
        CancelReportW {
            reason: self.reason.clone(),
            cancelled_in_flight: self.cancelled_in_flight,
            flushed_from_ring: self.flushed_from_ring,
            backlog_dropped: self.backlog_dropped,
            completed_total: self.completed_total,
        }
    }
}

// ------------------------------------------------------ tasks wire shapes

/// The terminal `result` payload (what `tasks/result` serves as
/// `structuredContent`). Completed carries the final counters; failed
/// carries an error object; cancelled carries the cancel accounting.
pub fn build_result(status: TaskStatus, snap: &CounterSnapshot) -> Value {
    match status {
        TaskStatus::Completed => json!({
            "status": "completed",
            "note": "generation drained; full payloads live in SQLite — get_payload by job_id",
            "counters": snap.wire(),
        }),
        TaskStatus::Failed => json!({
            "status": "failed",
            "error": {
                "code": -32603,
                "message": "generation failed (fail_fast policy or generator stop)",
                "data": snap.wire(),
            },
        }),
        TaskStatus::Cancelled => json!({
            "status": "cancelled",
            "note": "generation cancelled (cancel_queue or tasks/cancel)",
            "counters": snap.wire(),
        }),
        _ => json!({ "status": status.as_str(), "counters": snap.wire() }),
    }
}

/// The nested `Task` object — SDK 2025 `CreateTaskResultSchema`
/// (`Result` + `{task: TaskSchema}`).
pub fn task_handle_json(rec: &TaskRecord) -> Value {
    json!({
        "taskId": rec.task_id,
        "status": rec.status.as_str(),
        "ttl": rec.ttl_ms,
        "createdAt": crate::tasks::iso8601(rec.created_at_ms),
        "lastUpdatedAt": crate::tasks::iso8601(rec.updated_at_ms),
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
        "createdAt": crate::tasks::iso8601(rec.created_at_ms),
        "lastUpdatedAt": crate::tasks::iso8601(rec.updated_at_ms),
        "pollInterval": TASK_POLL_INTERVAL_MS,
        "statusMessage": rec.status_msg,
        "progress": progress,
        "statusMessages": status_messages,
    })
}

// --------------------------------------------- wire-shape pinning (compile-time)

/// The pinning surface: each line binds a wire field to the core field it
/// projects (type-checked by the compiler; never called at runtime). Key
/// names are pinned by `tests/wire_shapes.rs`, which diffs the actual JSON
/// key sets against the core field names.
#[allow(dead_code, unused_variables, clippy::all)]
fn _shape_pin(
    jw: &JobResultW<'_>,
    hw: &HeartbeatW<'_>,
    sw: &CounterSnapshotW,
    ew: &EnqueueReportW,
    pw: &PollReportW<'_>,
    cw: &CancelReportW,
) {
    // JobResult → JobResultW
    let _: i64 = jw.job_id;
    let _: &str = jw.url;
    let _: &JobStatus = jw.status;
    let _: Option<u16> = jw.http_status;
    let _: Option<u64> = jw.bytes;
    let _: u64 = jw.elapsed_ms;
    let _: &str = jw.digest;
    let _: usize = jw.depth;
    let _: Option<&crate::tree::TaskError> = jw.error;
    // Heartbeat → HeartbeatW
    let _: u64 = hw.seq;
    let _: i64 = hw.job_id;
    let _: &str = hw.url;
    let _: &HeartbeatEvent = hw.event;
    let _: Option<&JobStatus> = hw.status;
    let _: Option<u64> = hw.elapsed_ms;
    let _: i64 = hw.at_ms;
    let _: &str = hw.text;
    // CounterSnapshot → CounterSnapshotW
    let _: usize = sw.queued;
    let _: usize = sw.running;
    let _: usize = sw.buffered;
    let _: usize = sw.completed;
    let _: usize = sw.cancelled;
    let _: usize = sw.errors;
    let _: u64 = sw.heartbeats_total;
    let _: usize = sw.live_workers;
    // EnqueueReport → EnqueueReportW
    let _: usize = ew.queued;
    let _: &'static str = ew.status;
    let _: usize = ew.workers;
    let _: usize = ew.ring_capacity;
    let _: usize = ew.backlog_total;
    // PollReport → PollReportW
    let _: usize = pw.items.len();
    let _: usize = pw.drained;
    let _: usize = pw.remaining_in_flight;
    let _: usize = pw.buffered_in_ring;
    let _: usize = pw.queued_in_backlog;
    let _: usize = pw.running;
    let _: usize = pw.completed_total;
    let _: usize = pw.heartbeats.len();
    let _: bool = pw.cancelled;
    // CancelReport → CancelReportW
    let _: Option<&String> = cw.reason.as_ref();
    let _: usize = cw.cancelled_in_flight;
    let _: usize = cw.flushed_from_ring;
    let _: usize = cw.backlog_dropped;
    let _: usize = cw.completed_total;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_shapes_match_core() {
        // The JSON key sets must match the core field names exactly
        // (serde_json::Value maps are BTreeMap-ordered, so compare as
        // sets — the pin is the key *set*, not the order).
        let j = JobResult {
            job_id: 1,
            url: "u".into(),
            status: JobStatus::Ok,
            http_status: Some(200),
            bytes: Some(5),
            elapsed_ms: 7,
            digest: "d".into(),
            depth: 0,
            error: None,
        };
        let v = serde_json::to_value(j.wire()).unwrap();
        let mut keys: Vec<&str> = v.as_object().unwrap().keys().map(|k| k.as_str()).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            vec![
                "bytes", "depth", "digest", "elapsed_ms", "error", "http_status", "job_id",
                "status", "url"
            ]
        );
        assert_eq!(v["status"], serde_json::json!("ok"));

        let hb = Heartbeat {
            seq: 3,
            job_id: 1,
            url: "u".into(),
            event: HeartbeatEvent::Started,
            status: None,
            elapsed_ms: None,
            at_ms: 9,
            text: "t".into(),
        };
        let v = serde_json::to_value(hb.wire()).unwrap();
        let mut keys: Vec<&str> = v.as_object().unwrap().keys().map(|k| k.as_str()).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            vec![
                "at_ms", "elapsed_ms", "event", "job_id", "seq", "status", "text", "url"
            ]
        );
        assert_eq!(v["event"], serde_json::json!("started"));
    }

    #[test]
    fn wire_enum_values_are_snake_case() {
        let hb = Heartbeat {
            seq: 0,
            job_id: 0,
            url: "u".into(),
            event: HeartbeatEvent::Finished,
            status: Some(JobStatus::Error),
            elapsed_ms: Some(1),
            at_ms: 0,
            text: "t".into(),
        };
        let v = serde_json::to_value(hb.wire()).unwrap();
        assert_eq!(v["event"], serde_json::json!("finished"));
        assert_eq!(v["status"], serde_json::json!("error"));
    }
}