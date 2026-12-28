//! Baseline benchmark for the MPSC backpressure pipeline.
//!
//! Prerequisite: the fixture server running —
//!   python tools/fixture_server.py 18099
//!
//! Run:  cargo run --example bench -- [http://127.0.0.1:18099]
//!
//! Bench 1 — throughput: N=40 URLs with deterministic mixed delays
//! (200–2500 ms), K=10 workers. Wall time from enqueue to full drain vs
//! the serial equivalent (sum of delays).
//!
//! Bench 2 — early exit: 40 URLs, one of which (/target, 1200 ms) carries
//! THE-ANSWER. Driven like an orchestrator: poll in batches, and the moment
//! a batch's digest contains the answer, cancel_queue. Reports wall time to
//! answer, jobs completed before cancel, and jobs wasted.

use std::process::Stdio;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};

struct Driver {
    child: Child,
    stdin: tokio::process::ChildStdin,
    reader: BufReader<tokio::process::ChildStdout>,
    next_id: i64,
}

impl Driver {
    async fn spawn(db_path: &std::path::Path, workers: usize) -> Self {
        // CARGO_BIN_EXE_* is set for integration tests, not examples;
        // resolve the sibling binary instead: target/debug/mpsc-mcp[.exe].
        let mut bin = std::env::current_exe()
            .expect("current_exe")
            .parent()
            .and_then(|p| p.parent())
            .expect("target dir")
            .to_path_buf();
        bin.push("mpsc-mcp");
        if cfg!(windows) {
            bin.set_extension("exe");
        }
        let mut child = Command::new(bin)
            .env("BP_DB", db_path)
            .env("BP_WORKERS", workers.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn mpsc-mcp");
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        Self {
            child,
            stdin,
            reader: BufReader::new(stdout),
            next_id: 1,
        }
    }

    async fn tool(&mut self, name: &str, args: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        let req = json!({ "jsonrpc": "2.0", "id": id, "method": "tools/call",
                          "params": { "name": name, "arguments": args } });
        self.stdin
            .write_all(serde_json::to_string(&req).unwrap().as_bytes())
            .await
            .unwrap();
        self.stdin.write_all(b"\n").await.unwrap();
        self.stdin.flush().await.unwrap();
        let mut line = String::new();
        tokio::time::timeout(Duration::from_secs(120), self.reader.read_line(&mut line))
            .await
            .expect("read timeout")
            .expect("read error");
        let resp: Value = serde_json::from_str(line.trim()).expect("response JSON");
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        serde_json::from_str(text).expect("tool text JSON")
    }
}

fn delays(n: usize) -> Vec<u64> {
    (0..n).map(|i| (200 + ((i * 397) % 2300)) as u64).collect()
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let base = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "http://127.0.0.1:18099".to_string());
    let n = 40;
    let workers = 10;
    let db = std::env::temp_dir().join(format!("mpsc-mcp-bench-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&db);

    // ---------------------------------------------------- bench 1: throughput
    let dl = delays(n);
    let serial_ms: u64 = dl.iter().sum();
    let urls: Vec<Value> = dl.iter().map(|d| json!(format!("{base}/slow/{d}"))).collect();

    let mut d = Driver::spawn(&db, workers).await;
    let t0 = Instant::now();
    d.tool("enqueue_downloads", json!({ "urls": urls })).await;
    let mut got = 0usize;
    let mut batches = 0usize;
    let mut first_batch_ms = 0u128;
    while got < n {
        let poll = d
            .tool("poll_completed", json!({ "max_items": 20, "wait_ms": 1500 }))
            .await;
        let items = poll["items"].as_array().unwrap().clone();
        if !items.is_empty() {
            batches += 1;
            if first_batch_ms == 0 {
                first_batch_ms = t0.elapsed().as_millis();
            }
            got += items.len();
        }
    }
    let wall = t0.elapsed();
    println!("== BENCH 1: throughput (n={n}, workers={workers}, debug build) ==");
    println!("delays          : {} ms total (min {} / max {})", serial_ms, dl.iter().min().unwrap(), dl.iter().max().unwrap());
    println!("serial baseline : {:.1} s", serial_ms as f64 / 1000.0);
    println!("pipeline wall   : {:.2} s", wall.as_secs_f64());
    println!("speedup         : {:.1}x", serial_ms as f64 / 1000.0 / wall.as_secs_f64());
    println!("first result    : {} ms after enqueue", first_batch_ms);
    println!("drain batches   : {batches} (max_items=20, wait 1500 ms)");
    println!("drained         : {got}/{n}");

    // ------------------------------------------------------ bench 2: early exit
    // 39 mixed-delay pages + /target (1200 ms) at index 27 carrying
    // THE-ANSWER. Serial scan would reach it after sum(delays[..27]).
    let target_idx = 27usize;
    let mut urls2: Vec<Value> = Vec::new();
    let mut dl2: Vec<u64> = Vec::new();
    for i in 0..n {
        if i == target_idx {
            urls2.push(json!(format!("{base}/target")));
            dl2.push(1200);
        } else {
            let dly = (300 + ((i * 271) % 2200)) as u64;
            urls2.push(json!(format!("{base}/slow/{dly}")));
            dl2.push(dly);
        }
    }
    let serial_to_target: u64 = dl2[..=target_idx].iter().sum();

    let mut d2 = Driver::spawn(&db, workers).await;
    let t1 = Instant::now();
    d2.tool("enqueue_downloads", json!({ "urls": urls2 })).await;
    let mut answer_ms = None;
    let mut completed_at_cancel = 0u64;
    let mut cancel = Value::Null;
    loop {
        let poll = d2
            .tool("poll_completed", json!({ "max_items": 10, "wait_ms": 700 }))
            .await;
        let items = poll["items"].as_array().unwrap().clone();
        let hit = items.iter().any(|i| {
            i["digest"]
                .as_str()
                .unwrap_or("")
                .contains("THE-ANSWER")
        });
        if hit {
            answer_ms = Some(t1.elapsed().as_millis());
            completed_at_cancel = poll["completed_total"].as_u64().unwrap_or(0);
            cancel = d2
                .tool("cancel_queue", json!({ "reason": "answer found at index 27" }))
                .await;
            break;
        }
        if t1.elapsed().as_secs() > 60 {
            break; // safety valve
        }
    }
    let wall2 = answer_ms.map(|ms| ms as f64 / 1000.0).unwrap_or(f64::NAN);
    println!();
    println!("== BENCH 2: early exit (target at index {target_idx}/{n}, 1200 ms) ==");
    println!("serial baseline : {:.1} s to reach index {target_idx}", serial_to_target as f64 / 1000.0);
    println!("answer at       : {wall2:.2} s");
    if let Some(ms) = answer_ms {
        println!("speedup         : {:.1}x", serial_to_target as f64 / ms as f64);
    }
    println!("completed at cancel : {completed_at_cancel}");
    println!(
        "cancel report     : cancelled_in_flight={} backlog_dropped={} flushed_from_ring={}",
        cancel["cancelled_in_flight"], cancel["backlog_dropped"], cancel["flushed_from_ring"]
    );
    let wasted = cancel["cancelled_in_flight"].as_u64().unwrap_or(0)
        + cancel["backlog_dropped"].as_u64().unwrap_or(0)
        + cancel["flushed_from_ring"].as_u64().unwrap_or(0);
    println!("wasted jobs     : {wasted} (never answered, never read)");

    drop(d2.stdin);
    let _ = tokio::time::timeout(Duration::from_secs(5), d2.child.wait()).await;
    drop(d.stdin);
    let _ = tokio::time::timeout(Duration::from_secs(5), d.child.wait()).await;
    let _ = std::fs::remove_file(&db);
    let _ = std::fs::remove_file(format!("{}-wal", db.display()));
    let _ = std::fs::remove_file(format!("{}-shm", db.display()));
}