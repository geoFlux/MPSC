//! End-to-end smoke test: spawn the real binary, drive it over stdio
//! JSON-RPC (the exact transport Strata's harness speaks), against an
//! in-process fixture HTTP server with controllable per-URL delays.
//!
//! Proves: handshake, tools/list, out-of-order arrival over real sockets,
//! digest + SQLite offload + get_payload, http/error statuses, cancel
//! semantics, generation respawn, clean shutdown on stdin EOF.

use std::process::Stdio;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_mpsc-mcp")
}

// ------------------------------------------------------------- fixture HTTP

fn route(path: &str) -> (&'static str, &'static str, Vec<u8>) {
    if let Some(rest) = path.strip_prefix("/slow/") {
        let ms: u64 = rest.parse().unwrap_or(0);
        let body = format!(
            "<html><head><title>Fixture {ms}</title></head><body>\
             <p>MARKER-{ms} the quick answer sits here.</p>\
             <p>{}</p></body></html>",
            "padding text. ".repeat(120)
        );
        return ("200 OK", "text/html; charset=utf-8", body.into_bytes());
    }
    match path {
        "/plain" => ("200 OK", "text/plain", b"PLAINTEXT-OK marker".to_vec()),
        "/404" => ("404 Not Found", "text/html", b"<html>nope</html>".to_vec()),
        "/big" => ("200 OK", "text/plain", vec![b'x'; 3 * 1024 * 1024]),
        _ => ("200 OK", "text/plain", b"root".to_vec()),
    }
}

/// Spawn the fixture server; `/slow/{ms}` sleeps before responding.
async fn fixture_server() -> u16 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let (mut sock, _) = match listener.accept().await {
                Ok(x) => x,
                Err(_) => break,
            };
            tokio::spawn(async move {
                // Read request headers (GET — no body).
                let mut buf = [0u8; 4096];
                let mut acc = String::new();
                loop {
                    match sock.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            acc.push_str(&String::from_utf8_lossy(&buf[..n]));
                            if acc.contains("\r\n\r\n") || acc.len() > 65_536 {
                                break;
                            }
                        }
                    }
                }
                let path = acc
                    .lines()
                    .next()
                    .and_then(|l| l.split(' ').nth(1))
                    .unwrap_or("/")
                    .to_string();
                // /slow/{ms} sleeps after headers are read.
                let delay_ms = path
                    .strip_prefix("/slow/")
                    .and_then(|r| r.parse::<u64>().ok())
                    .unwrap_or(0);
                if delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                let (status, ctype, body) = route(&path);
                let head = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = sock.write_all(head.as_bytes()).await;
                let _ = sock.write_all(&body).await;
                let _ = sock.shutdown().await;
            });
        }
    });
    port
}

// ------------------------------------------------------------------- driver

struct Driver {
    child: Child,
    stdin: tokio::process::ChildStdin,
    reader: BufReader<tokio::process::ChildStdout>,
    next_id: i64,
}

impl Driver {
    /// Send one request frame, read frames until one carries an `id` —
    /// skipping the id-less true-push `notifications/message` frames the
    /// notifier interleaves on stdout — assert the id echo, return the frame.
    async fn call(&mut self, method: &str, params: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        let req = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        let frame = serde_json::to_string(&req).unwrap();
        self.stdin.write_all(frame.as_bytes()).await.unwrap();
        self.stdin.write_all(b"\n").await.unwrap();
        self.stdin.flush().await.unwrap();

        loop {
            let mut line = String::new();
            let n = tokio::time::timeout(Duration::from_secs(45), self.reader.read_line(&mut line))
                .await
                .expect("read timeout")
                .expect("read error");
            assert!(n > 1, "empty response line");
            let resp: Value = serde_json::from_str(line.trim())
                .unwrap_or_else(|e| panic!("bad response JSON ({e}): {line}"));
            // A true-push notification carries `method` and no `id`; skip it
            // until this frame's response (which carries `id`) arrives.
            if resp.get("id").is_none() {
                continue;
            }
            assert_eq!(
                resp.get("id").and_then(|v| v.as_i64()),
                Some(id),
                "id echo mismatch for {method}: {resp}"
            );
            assert!(resp.get("error").is_none(), "jsonrpc error for {method}: {resp}");
            return resp;
        }
    }

    /// tools/call → parsed JSON from the text content.
    async fn tool(&mut self, name: &str, args: Value) -> Value {
        let resp = self.call("tools/call", json!({ "name": name, "arguments": args })).await;
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        serde_json::from_str(text).unwrap_or_else(|e| panic!("tool {name} text not JSON ({e}): {text}"))
    }
}

async fn spawn_driver(db_path: &std::path::Path) -> Driver {
    let mut child = Command::new(bin())
        .env("BP_DB", db_path)
        .env("BP_WORKERS", "4")
        .env("BP_PREVIEW_CHARS", "400")
        .env("BP_FETCH_TIMEOUT_S", "20")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn mpsc-mcp");
    let stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    Driver {
        child,
        stdin,
        reader: BufReader::new(stdout),
        next_id: 1,
    }
}

// -------------------------------------------------------------------- test

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stdio_end_to_end() {
    let port = fixture_server().await;
    let base = format!("http://127.0.0.1:{port}");
    let db_path = std::env::temp_dir().join(format!("mpsc-mcp-smoke-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&db_path);

    let mut d = spawn_driver(&db_path).await;

    // 1. initialize — protocol version echoed, serverInfo present.
    let init = d
        .call(
            "initialize",
            json!({ "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": { "name": "smoke", "version": "0" } }),
        )
        .await;
    assert_eq!(init["result"]["protocolVersion"], "2025-06-18");
    assert_eq!(init["result"]["serverInfo"]["name"], "mpsc-backpressure");
    // notifications need no answer
    d.call_noreply("notifications/initialized", json!({})).await;

    // 2. tools/list — eight tools (four original + the §6 trio + enqueue_tree).
    let list = d.call("tools/list", json!({})).await;
    let names: Vec<&str> = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        vec![
            "enqueue_downloads",
            "enqueue_tree",
            "poll_completed",
            "cancel_queue",
            "get_payload",
            "pause_queue",
            "resume_queue",
            "poll_until",
        ]
    );

    // 3. enqueue six urls: two 5s slowpokes, one 100ms, plain, 404, big.
    let urls = json!([
        format!("{base}/slow/5000"),
        format!("{base}/slow/100"),
        format!("{base}/slow/5000"),
        format!("{base}/plain"),
        format!("{base}/404"),
        format!("{base}/big"),
    ]);
    let enq = d.tool("enqueue_downloads", json!({ "urls": urls })).await;
    assert_eq!(enq["queued"], 6);
    assert_eq!(enq["status"], "running");

    // 4. Drain the fast jobs. A poll waits only for the FIRST item and
    //    then try_recv's the rest — so, like a real orchestrator, poll
    //    repeatedly until the four fast jobs (100ms, plain, 404, big)
    //    have all landed; the two 5s slowpokes are still in flight, which
    //    is the out-of-order arrival proof.
    let mut fast: Vec<Value> = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    while fast.len() < 4 && tokio::time::Instant::now() < deadline {
        let poll = d
            .tool("poll_completed", json!({ "max_items": 10, "wait_ms": 1500 }))
            .await;
        let items = poll["items"].as_array().unwrap().clone();
        if !items.is_empty() {
            eprintln!("drain batch: {}", poll);
        }
        fast.extend(items);
    }
    assert_eq!(fast.len(), 4, "four fast jobs expected, got {fast:?}");
    let mut fast_urls: Vec<String> = fast
        .iter()
        .map(|i| i["url"].as_str().unwrap().to_string())
        .collect();
    fast_urls.sort();
    for expect in ["/404", "/big", "/plain", "/slow/100"] {
        assert!(
            fast_urls.iter().any(|u| u.ends_with(expect)),
            "missing {expect} in first drain: {fast_urls:?}"
        );
    }
    // digest of the 100ms fixture: title + MARKER, truncated at 400 chars.
    let b_item = fast
        .iter()
        .find(|i| i["url"].as_str().unwrap().ends_with("/slow/100"))
        .unwrap();
    let digest = b_item["digest"].as_str().unwrap();
    assert!(digest.contains("MARKER-100"), "digest missing marker: {digest}");
    assert!(digest.len() <= 460, "digest should be truncated near 400 chars: {}", digest.len());
    let b_job = b_item["job_id"].as_i64().unwrap();
    // 404 flows as http status, body discarded.
    let e404 = fast
        .iter()
        .find(|i| i["url"].as_str().unwrap().ends_with("/404"))
        .unwrap();
    assert_eq!(e404["status"], "http");
    assert_eq!(e404["http_status"], 404);

    // 5. get_payload — full offloaded text from SQLite.
    let payload = d.tool("get_payload", json!({ "job_id": b_job })).await;
    assert!(payload["text"].as_str().unwrap().contains("MARKER-100"));
    assert_eq!(payload["url"].as_str().unwrap().ends_with("/slow/100"), true);
    assert_eq!(payload["truncated"], false);

    // 6. poll again: the two 5s slowpokes land → everything complete.
    //    (Drain loop: the twins finish milliseconds apart; one poll's
    //    try_recv can easily beat the sibling into the ring.)
    let mut slowpokes: Vec<Value> = Vec::new();
    let deadline2 = tokio::time::Instant::now() + Duration::from_secs(9);
    while slowpokes.len() < 2 && tokio::time::Instant::now() < deadline2 {
        let poll = d
            .tool("poll_completed", json!({ "max_items": 10, "wait_ms": 2000 }))
            .await;
        slowpokes.extend(poll["items"].as_array().unwrap().clone());
    }
    assert_eq!(slowpokes.len(), 2, "slowpokes: {slowpokes:?}");
    let state = d
        .tool("poll_completed", json!({ "max_items": 10, "wait_ms": 200 }))
        .await;
    assert_eq!(state["completed_total"], 6, "{state}");
    assert_eq!(state["remaining_in_flight"], 0, "{state}");

    // 7. cancel phase: six 30s jobs, 4 workers grab four, cancel the
    //    generation, then a fresh enqueue must respawn the pool.
    let slow6: Value = json!((0..6).map(|_| format!("{base}/slow/30000")).collect::<Vec<_>>());
    let enq2 = d.tool("enqueue_downloads", json!({ "urls": slow6 })).await;
    assert_eq!(enq2["queued"], 6);
    tokio::time::sleep(Duration::from_millis(300)).await; // let 4 workers claim
    let cancel = d.tool("cancel_queue", json!({ "reason": "smoke early exit" })).await;
    assert_eq!(cancel["cancelled_in_flight"], 6, "{cancel}");
    assert_eq!(cancel["backlog_dropped"], 2, "{cancel}");
    assert_eq!(cancel["flushed_from_ring"], 0);

    let poll3 = d.tool("poll_completed", json!({ "max_items": 10, "wait_ms": 250 })).await;
    assert_eq!(poll3["drained"], 0);
    assert_eq!(poll3["remaining_in_flight"], 0);

    // 8. fresh generation after cancel.
    d.tool("enqueue_downloads", json!({ "urls": [format!("{base}/slow/120")] })).await;
    let poll4 = d.tool("poll_completed", json!({ "max_items": 10, "wait_ms": 2000 })).await;
    assert_eq!(poll4["drained"], 1, "respawned pool: {poll4}");

    // 8b. enqueue_tree — the runner-driven crawl path over stdio. A wave of
    //     three children where the 2nd repeats the 1st's DOI and the 3rd
    //     repeats the 1st's URL: the drain's seen-set must skip both dups and
    //     enqueue only the unique child. Proves the tool dispatch, the items
    //     parse, spawn_crawl, and DOI+URL dedup end-to-end over the wire.
    let tree = d
        .tool(
            "enqueue_tree",
            json!({
                "items": [
                    { "url": format!("{base}/plain"), "doi": "10.1/aaa" },
                    { "url": format!("{base}/plain2"), "doi": "10.1/aaa" },
                    { "url": format!("{base}/plain") },
                ]
            }),
        )
        .await;
    assert_eq!(tree["status"], "crawling", "{tree}");
    assert_eq!(tree["items"], 3, "{tree}");
    assert_eq!(tree["dedupe"], true, "{tree}");
    let mut tree_items: Vec<Value> = Vec::new();
    let deadline3 = tokio::time::Instant::now() + Duration::from_secs(6);
    while tree_items.len() < 1 && tokio::time::Instant::now() < deadline3 {
        let poll = d
            .tool("poll_completed", json!({ "max_items": 10, "wait_ms": 1000 }))
            .await;
        tree_items.extend(poll["items"].as_array().unwrap().clone());
    }
    assert_eq!(
        tree_items.len(),
        1,
        "enqueue_tree seen-set dedup: only the unique child enqueues, got {tree_items:?}"
    );
    assert!(
        tree_items[0]["url"].as_str().unwrap().ends_with("/plain"),
        "the enqueued child should be the unique /plain: {tree_items:?}"
    );

    // 9. EOF → clean shutdown.
    drop(d.stdin);
    let status = tokio::time::timeout(Duration::from_secs(10), d.child.wait())
        .await
        .expect("child did not exit after stdin EOF")
        .unwrap();
    assert!(status.success(), "exit code: {status}");

    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(format!("{}-wal", db_path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", db_path.display()));
}

impl Driver {
    /// Send a frame with no id (notification) — nothing comes back.
    async fn call_noreply(&mut self, method: &str, params: Value) {
        let req = json!({ "jsonrpc": "2.0", "method": method, "params": params });
        let frame = serde_json::to_string(&req).unwrap();
        self.stdin.write_all(frame.as_bytes()).await.unwrap();
        self.stdin.write_all(b"\n").await.unwrap();
        self.stdin.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}