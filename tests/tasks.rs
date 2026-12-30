//! tests/tasks.rs — §5 task lifecycle: the in-process matrix (working →
//! completed / input_required → resume → completed / cancelled / failed /
//! interrupted-on-restart / heartbeat bridge) plus the stdio full flow
//! (tasks-capable enqueue → task handle → tasks/get → tasks/result →
//! tasks/list → tasks/cancel) and the legacy-leg bare report.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{drain_all, make_pipe, temp_store, FaultyFetcher, McpDriver, MockHttp};
use mpsc_mcp::pipeline::{now_ms, Pipeline};
use mpsc_mcp::store::Store;
use mpsc_mcp::tasks::{self, TaskRecord, TaskStatus};
use mpsc_mcp::tree::{CrawlBudget, ErrorPolicy};
use serde_json::{json, Value};

/// Mint a task row + spawn its monitor — exactly what the stdio server's
/// tools/call does when the client declares the tasks capability.
async fn start_task<F: mpsc_mcp::pipeline::Fetcher + 'static>(
    pipe: &Arc<Pipeline<F>>,
    store: &Arc<Store>,
) -> String {
    let task_id = tasks::mint_task_id(Some(store)).await;
    let snap = pipe.counter_snapshot();
    let now = now_ms();
    let rec = TaskRecord {
        task_id: task_id.clone(),
        queue_id: "default".to_string(),
        status: TaskStatus::Working,
        status_msg: Some(tasks::status_message(TaskStatus::Working, None, None, &snap)),
        counters_json: serde_json::to_string(&snap).unwrap_or_else(|_| "{}".to_string()),
        created_at_ms: now,
        updated_at_ms: now,
        ttl_ms: tasks::TASK_TTL_MS,
        result_json: None,
    };
    store.task_put(&rec).await.unwrap();
    tasks::spawn_task_monitor(Arc::clone(pipe), Arc::clone(store), task_id.clone());
    task_id
}

/// Poll the task row until terminal (or timeout); returns the last record.
async fn wait_task(store: &Arc<Store>, task_id: &str, timeout: Duration) -> TaskRecord {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let rec = store.task_get(task_id).await.unwrap().expect("task row");
        if rec.status.is_terminal() || tokio::time::Instant::now() > deadline {
            return rec;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Poll the task row until it reaches `want` (or timeout); returns the
/// last record (the assert shows where it got stuck).
async fn wait_status(store: &Arc<Store>, task_id: &str, want: TaskStatus, timeout: Duration) -> TaskRecord {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let rec = store.task_get(task_id).await.unwrap().expect("task row");
        if rec.status == want || tokio::time::Instant::now() > deadline {
            return rec;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn no_budget() -> CrawlBudget {
    CrawlBudget { max_depth: None, max_children: None }
}

// ------------------------------------------------------- lifecycle matrix

/// working → completed: two fast fetches, the monitor lands the terminal
/// row with the counters result.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lifecycle_working_to_completed() {
    let f = FaultyFetcher::new()
        .with("http://x/a", 50)
        .with("http://x/b", 80);
    let store = temp_store("tasks-completed");
    let pipe = make_pipe(f, 2, 8, Some(Arc::clone(&store)), None);
    let task_id = start_task(&pipe, &store).await;

    pipe.enqueue_workers(
        vec!["http://x/a".to_string(), "http://x/b".to_string()],
        None,
        None,
    )
    .await;

    // Immediately after enqueue: the row says working.
    let rec = store.task_get(&task_id).await.unwrap().unwrap();
    assert_eq!(rec.status, TaskStatus::Working);
    assert!(rec.task_id.starts_with("gen_"), "id shape: {}", rec.task_id);

    drain_all(&pipe, Duration::from_secs(10)).await;

    // The monitor ticks every 250ms; the terminal row lands within a
    // couple of ticks.
    let rec = wait_task(&store, &task_id, Duration::from_secs(5)).await;
    assert_eq!(rec.status, TaskStatus::Completed, "drained → completed");
    let result: Value = serde_json::from_str(rec.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(result["counters"]["completed"], 2, "result carries counters");
    assert!(rec.updated_at_ms >= rec.created_at_ms);
}

/// tripwire → input_required → tasks/update resume → completed: two err
/// URLs trip the threshold (2), the slow OK URL waits in the backlog, the
/// pause maps the task to input_required, resume drains it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lifecycle_tripwire_input_required_resume() {
    let f = FaultyFetcher::new().with("http://x/slow", 400);
    let store = temp_store("tasks-tripwire");
    let pipe = make_pipe(f, 2, 8, Some(Arc::clone(&store)), None);
    pipe.configure_crawl(no_budget(), ErrorPolicy::Tripwire, 2, false)
        .await;
    let task_id = start_task(&pipe, &store).await;

    pipe.enqueue_workers(
        vec![
            "http://x/err1".to_string(),
            "http://x/err2".to_string(),
            "http://x/slow".to_string(),
        ],
        None,
        None,
    )
    .await;

    // Both errors land fast; the tripwire pauses the generation; the
    // monitor maps PAUSED → input_required. (The slow URL may finish or
    // park depending on scheduling — PAUSED wins the mapping either way.)
    let rec = wait_status(&store, &task_id, TaskStatus::InputRequired, Duration::from_secs(5)).await;
    assert_eq!(rec.status, TaskStatus::InputRequired, "tripwire pause: {rec:?}");
    let msg = rec.status_msg.clone().unwrap_or_default();
    assert!(msg.contains("tripwire"), "status message carries the reason: {msg}");

    // tasks/update resume (the stdio arm calls pipe.resume() the same way).
    pipe.resume();
    drain_all(&pipe, Duration::from_secs(10)).await;

    let rec = wait_task(&store, &task_id, Duration::from_secs(5)).await;
    assert_eq!(rec.status, TaskStatus::Completed, "resume drains → completed");
}

/// cancel → cancelled: in-flight fetches abort, the terminal row carries
/// the cancelled result with counters.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lifecycle_cancel() {
    let f = FaultyFetcher::new()
        .with("http://x/a", 800)
        .with("http://x/b", 800);
    let store = temp_store("tasks-cancel");
    let pipe = make_pipe(f, 2, 8, Some(Arc::clone(&store)), None);
    let task_id = start_task(&pipe, &store).await;

    pipe.enqueue_workers(
        vec!["http://x/a".to_string(), "http://x/b".to_string()],
        None,
        None,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(150)).await; // both in flight
    let rep = pipe.cancel(None).await;
    assert!(rep.cancelled_in_flight >= 1, "cancel accounted: {rep:?}");

    let rec = wait_task(&store, &task_id, Duration::from_secs(5)).await;
    assert_eq!(rec.status, TaskStatus::Cancelled);
    let result: Value = serde_json::from_str(rec.result_json.as_deref().unwrap()).unwrap();
    assert!(result["counters"].is_object(), "cancelled carries counters: {result}");
}

/// fail_fast → failed: the first fetch error stops the generation; the
/// result carries the -32603 error shape.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lifecycle_fail_fast() {
    let f = FaultyFetcher::new();
    f.set_fail_at(1, true); // every attempt fails
    let store = temp_store("tasks-failfast");
    let pipe = make_pipe(f, 2, 8, Some(Arc::clone(&store)), None);
    pipe.configure_crawl(no_budget(), ErrorPolicy::FailFast, 0, false)
        .await;
    let task_id = start_task(&pipe, &store).await;

    pipe.enqueue_workers(
        vec!["http://x/a".to_string(), "http://x/b".to_string()],
        None,
        None,
    )
    .await;

    let rec = wait_task(&store, &task_id, Duration::from_secs(5)).await;
    assert_eq!(rec.status, TaskStatus::Failed);
    let result: Value = serde_json::from_str(rec.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(result["error"]["code"], -32603, "failed result shape");
}

/// interrupted on restart: a task the monitor was driving when the process
/// died never reaches a terminal state by itself — reopen + mark_interrupted
/// fails it with the restart message.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lifecycle_interrupted_on_restart() {
    let path = std::env::temp_dir().join(format!(
        "mpsc-mcp-test-tasks-int-{}.db",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);

    let task_id = {
        let store = Store::open(&path).unwrap();
        let snap = mpsc_mcp::pipeline::CounterSnapshot {
            queued: 1,
            running: 1,
            buffered: 0,
            completed: 0,
            cancelled: 0,
            errors: 0,
            heartbeats_total: 0,
            live_workers: 2,
        };
        let now = now_ms();
        let rec = TaskRecord {
            task_id: "gen_deadbeef".to_string(),
            queue_id: "default".to_string(),
            status: TaskStatus::Working,
            status_msg: None,
            counters_json: serde_json::to_string(&snap).unwrap(),
            created_at_ms: now,
            updated_at_ms: now,
            ttl_ms: tasks::TASK_TTL_MS,
            result_json: None,
        };
        store.task_put(&rec).await.unwrap();
        "gen_deadbeef".to_string()
        // store drops here — the "process restarts"
    };

    let store2 = Store::open(&path).unwrap();
    let n = store2.mark_interrupted().await.unwrap();
    assert_eq!(n, 1, "one live task interrupted");
    let rec = store2.task_get(&task_id).await.unwrap().unwrap();
    assert_eq!(rec.status, TaskStatus::Failed);
    assert_eq!(
        rec.status_msg.as_deref(),
        Some("interrupted: server restarted")
    );
    // Idempotent: nothing left to interrupt.
    assert_eq!(store2.mark_interrupted().await.unwrap(), 0);

    let _ = std::fs::remove_file(&path);
}

/// heartbeat bridge: the status message carries the latest heartbeat
/// text as its tail (the monitor persists on message change).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lifecycle_heartbeat_bridge() {
    // Slow enough that the job is still in flight when we look — the
    // heartbeat tail must ride the WORKING message, not the terminal one.
    let f = FaultyFetcher::new().with("http://x/a", 1500);
    let store = temp_store("tasks-hb");
    let pipe = make_pipe(f, 1, 8, Some(Arc::clone(&store)), None);
    let task_id = start_task(&pipe, &store).await;

    pipe.enqueue_workers(vec!["http://x/a".to_string()], None, None)
        .await;
    // The worker claims and emits its started heartbeat; the monitor's
    // next tick sees the message change and persists it.
    tokio::time::sleep(Duration::from_millis(600)).await;

    let rec = store.task_get(&task_id).await.unwrap().unwrap();
    let msg = rec.status_msg.unwrap_or_default();
    assert!(
        msg.contains("task#"),
        "status message bridges the heartbeat: {msg}"
    );
}

// ------------------------------------------------------------- stdio flow

/// The full stdio task flow over the real binary: tasks-capable enqueue
/// → handle → poll → tasks/get completed → tasks/result → tasks/list,
/// then a cancel flow, then the legacy-leg bare report.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stdio_task_lifecycle() {
    let http = MockHttp::start().await;
    let db = std::env::temp_dir().join(format!(
        "mpsc-mcp-test-tasks-stdio-{}.db",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&db);
    let mut d = McpDriver::spawn(&db, &[]).await;

    // initialize — legacy leg, version echoed, resultType envelope,
    // tasks advertised through extensions.
    let init = d
        .call(
            "initialize",
            json!({
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": { "name": "tasks-test", "version": "0" }
            }),
        )
        .await;
    assert_eq!(init["result"]["protocolVersion"], "2025-06-18");
    assert_eq!(init["result"]["resultType"], "complete");
    assert!(
        init["result"]["capabilities"]["extensions"]["io.modelcontextprotocol/tasks"]
            .is_object(),
        "tasks advertised via extensions: {init}"
    );
    d.notify("notifications/initialized", json!({})).await;

    // --- tasks-capable enqueue ---------------------------------------
    let resp = d
        .call(
            "tools/call",
            json!({
                "name": "enqueue_downloads",
                "arguments": {
                    "urls": [
                        http.url("/plain"),
                        http.url("/plain"),
                        http.url("/slow/100"),
                    ]
                },
                "_meta": {
                    "io.modelcontextprotocol/clientCapabilities": { "tasks": {} }
                }
            }),
        )
        .await;
    let result = resp["result"].clone();
    assert_eq!(result["resultType"], "task", "task handle: {result}");
    let task_id = result["taskId"].as_str().unwrap().to_string();
    assert!(task_id.starts_with("gen_"), "id shape: {task_id}");
    assert_eq!(result["task"]["status"], "working");
    assert_eq!(result["task"]["taskId"], task_id);
    assert!(
        result["content"][0]["text"].as_str().unwrap().contains("queued"),
        "the report rides content: {result}"
    );

    // --- drain via the poll family ------------------------------------
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let poll = d
            .tool("poll_completed", json!({ "max_items": 10, "wait_ms": 1000 }))
            .await;
        if poll["completed_total"].as_u64().unwrap_or(0) >= 3
            || tokio::time::Instant::now() > deadline
        {
            break;
        }
    }

    // --- tasks/get → completed ----------------------------------------
    // The monitor ticks every 250ms; wait out the settle rather than
    // racing it.
    let g = {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut g = Value::Null;
        loop {
            g = d.call("tasks/get", json!({ "taskId": task_id })).await;
            if g["result"]["status"] == "completed" || tokio::time::Instant::now() > deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        g
    };
    assert_eq!(
        g["result"]["status"], "completed",
        "tasks/get completed: {g}"
    );
    assert!(
        g["result"]["statusMessages"].is_array(),
        "statusMessages ride the wire: {g}"
    );

    // --- tasks/result → the terminal result ---------------------------
    let r = d.call("tasks/result", json!({ "taskId": task_id })).await;
    assert_eq!(r["result"]["resultType"], "complete");
    assert_eq!(
        r["result"]["structuredContent"]["counters"]["completed"], 3,
        "result counters: {r}"
    );
    assert!(r["result"]["content"][0]["text"].is_string());

    // --- tasks/list ----------------------------------------------------
    let l = d.call("tasks/list", json!({})).await;
    let tasks = l["result"]["tasks"].as_array().unwrap().clone();
    assert_eq!(tasks.len(), 1, "one task: {l}");
    assert_eq!(tasks[0]["taskId"], task_id);

    // --- tasks/cancel flow ---------------------------------------------
    let resp = d
        .call(
            "tools/call",
            json!({
                "name": "enqueue_downloads",
                "arguments": {
                    "urls": [http.url("/slow/3000"), http.url("/slow/3000")]
                },
                "_meta": {
                    "io.modelcontextprotocol/clientCapabilities": { "tasks": {} }
                }
            }),
        )
        .await;
    let task_id2 = resp["result"]["taskId"].as_str().unwrap().to_string();

    // tasks/result before terminal → -32602.
    let r = d.call("tasks/result", json!({ "taskId": task_id2 })).await;
    assert_eq!(r["error"]["code"], -32602, "no result yet: {r}");

    let c = d.call("tasks/cancel", json!({ "taskId": task_id2 })).await;
    assert_eq!(c["result"]["status"], "cancelled", "tasks/cancel: {c}");

    // tasks/result now carries the cancelled result.
    let r = d.call("tasks/result", json!({ "taskId": task_id2 })).await;
    assert_eq!(r["result"]["resultType"], "complete");

    // Cancel again → already terminal, -32602.
    let c2 = d.call("tasks/cancel", json!({ "taskId": task_id2 })).await;
    assert_eq!(c2["error"]["code"], -32602, "already cancelled: {c2}");

    // --- legacy leg: no tasks capability → bare report -----------------
    let resp = d
        .call(
            "tools/call",
            json!({
                "name": "enqueue_downloads",
                "arguments": { "urls": [http.url("/plain")] }
            }),
        )
        .await;
    assert!(
        resp["result"]["task"].is_null() && resp["result"]["resultType"].is_null(),
        "legacy leg stays bare: {resp}"
    );

    // Unknown task id → -32602.
    let g = d.call("tasks/get", json!({ "taskId": "gen_nope" })).await;
    assert_eq!(g["error"]["code"], -32602, "unknown task: {g}");

    d.shutdown().await;
    let _ = std::fs::remove_file(&db);
}