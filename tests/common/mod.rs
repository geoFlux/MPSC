//! Shared test infrastructure for the integration suite.
//!
//! SQLite testing lessons applied here (see
//! `bridge-research/sqlite-testing-strategy.md`):
//!
//!  * **Harness in the repo** — [`MockHttp`] is an in-process Rust TCP
//!    server; no external runtime. (`tools/fixture_server.py` stays
//!    bench-only.)
//!  * **Determinism first** — [`wait_until`] polls counter *state*; tests
//!    assert state, order, and counters, never tight wall clocks. Deadlines
//!    are deadlock guards, generous by design.
//!  * **Fault injection** — `MockHttp::set_fail_at`, [`FaultyFetcher`]'s
//!    fail-at-N, and `Store::set_put_fail_at` are the SQLite instrumented-
//!    malloc shape: rig the fault point, loop until clean; fail-once and
//!    fail-always modes.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::process::{Child, Command};

use mpsc_mcp::fetch::Summarizer;
use mpsc_mcp::pipeline::{Fetcher, FetchOutcome, Job, Pipeline, PipelineConfig};
use mpsc_mcp::store::Store;

// ------------------------------------------------------------- wait helper

/// Poll `cond` every 10 ms until true or `timeout` elapses. Returns whether
/// the condition held. A deadlock guard, not a timing assertion.
pub async fn wait_until(timeout: Duration, cond: impl Fn() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if cond() {
            return true;
        }
        if Instant::now() >= deadline {
            return cond();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Drain until the queue is exhausted (AGENTS.md contract:
/// `remaining_in_flight == 0 && buffered_in_ring == 0`) or the guard — a
/// deadlock guard, not a timing assertion — expires.
pub async fn drain_all<F: mpsc_mcp::pipeline::Fetcher + 'static>(
    p: &Arc<mpsc_mcp::pipeline::Pipeline<F>>,
    guard: Duration,
) -> Vec<mpsc_mcp::pipeline::JobResult> {
    let mut items = Vec::new();
    let deadline = tokio::time::Instant::now() + guard;
    while tokio::time::Instant::now() < deadline {
        let rep = p.poll(20, 150).await;
        items.extend(rep.items);
        if !items.is_empty() && rep.remaining_in_flight == 0 && rep.buffered_in_ring == 0 {
            break;
        }
    }
    items
}

// ------------------------------------------------------------- mock http

/// In-process mock HTTP server. Routes are path-shaped; the knobs are
/// `set_fail_at` (fail the Nth connection outright — fetch-error anomaly)
/// and the captured request state (`hits`, `last_path`, `last_body`).
pub struct MockHttp {
    pub base: String,
    pub hits: Arc<AtomicUsize>,
    pub last_path: Arc<Mutex<String>>,
    pub last_body: Arc<Mutex<String>>,
    fail_at: Arc<AtomicUsize>,
}

impl MockHttp {
    pub async fn start() -> Arc<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let hits = Arc::new(AtomicUsize::new(0));
        let last_path = Arc::new(Mutex::new(String::new()));
        let last_body = Arc::new(Mutex::new(String::new()));
        let fail_at = Arc::new(AtomicUsize::new(0));
        let task_hits = Arc::clone(&hits);
        let task_last_path = Arc::clone(&last_path);
        let task_last_body = Arc::clone(&last_body);
        let task_fail_at = Arc::clone(&fail_at);
        tokio::spawn(async move {
            loop {
                let (mut sock, _) = match listener.accept().await {
                    Ok(x) => x,
                    Err(_) => break,
                };
                let hits = Arc::clone(&task_hits);
                let last_path = Arc::clone(&task_last_path);
                let last_body = Arc::clone(&task_last_body);
                let fail_at = Arc::clone(&task_fail_at);
                tokio::spawn(async move {
                    // Read request head (+ body when Content-Length present).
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
                    let (head, rest) = match acc.find("\r\n\r\n") {
                        Some(i) => (&acc[..i], &acc[i + 4..]),
                        None => (acc.as_str(), ""),
                    };
                    let mut path = "/".to_string();
                    let mut content_len = 0usize;
                    for (i, l) in head.lines().enumerate() {
                        if i == 0 {
                            path = l.split(' ').nth(1).unwrap_or("/").to_string();
                        } else if let Some(v) = l
                            .strip_prefix("Content-Length:")
                            .or_else(|| l.strip_prefix("content-length:"))
                        {
                            content_len = v.trim().parse().unwrap_or(0);
                        }
                    }
                    let mut body = rest.to_string();
                    while body.len() < content_len {
                        match sock.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => body.push_str(&String::from_utf8_lossy(&buf[..n])),
                        }
                    }
                    let hit = hits.fetch_add(1, Ordering::SeqCst) + 1;
                    *last_path.lock().unwrap() = path.clone();
                    *last_body.lock().unwrap() = body;

                    // Fault injection: fail the Nth connection outright.
                    if fail_at.load(Ordering::SeqCst) == hit {
                        let _ = sock.shutdown().await;
                        return;
                    }

                    // Anomaly routes that need raw socket behaviour.
                    if path == "/boom" {
                        // Connect-and-immediate-close → reqwest error.
                        let _ = sock.shutdown().await;
                        return;
                    }
                    if path == "/half" {
                        // Content-Length lies (1000), body sends 500 then
                        // closes → chunk error mid-body.
                        let head = "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 1000\r\nConnection: close\r\n\r\n";
                        let _ = sock.write_all(head.as_bytes()).await;
                        let _ = sock.write_all(&vec![b'y'; 500]).await;
                        let _ = sock.shutdown().await;
                        return;
                    }

                    // /slow/{ms} sleeps before responding.
                    if let Some(ms) = path
                        .strip_prefix("/slow/")
                        .and_then(|r| r.parse::<u64>().ok())
                    {
                        if ms > 0 {
                            tokio::time::sleep(Duration::from_millis(ms)).await;
                        }
                    }

                    let (status, ctype, body_bytes) = route(&path);
                    let mut head = format!(
                        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n",
                        body_bytes.len()
                    );
                    if let Some(ct) = ctype {
                        head = format!(
                            "HTTP/1.1 {status}\r\nContent-Type: {ct}\r\nContent-Length: {}\r\nConnection: close\r\n",
                            body_bytes.len()
                        );
                    }
                    head.push_str("\r\n");
                    let _ = sock.write_all(head.as_bytes()).await;
                    let _ = sock.write_all(&body_bytes).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        Arc::new(Self {
            base: format!("http://127.0.0.1:{port}"),
            hits,
            last_path,
            last_body,
            fail_at,
        })
    }

    pub fn url(&self, path: &str) -> String {
        format!("{}{}", self.base, path)
    }

    /// Fail the Nth connection (1-based). 0 disarms.
    pub fn set_fail_at(&self, n: usize) {
        self.fail_at.store(n, Ordering::SeqCst);
    }
}

fn route(path: &str) -> (&'static str, Option<&'static str>, Vec<u8>) {
    if let Some(rest) = path.strip_prefix("/slow/") {
        let ms: u64 = rest.parse().unwrap_or(0);
        let body = format!(
            "<html><head><title>Fixture {ms}</title></head><body>\
             <p>MARKER-{ms} the quick answer sits here.</p>\
             <p>{}</p></body></html>",
            "padding text. ".repeat(120)
        );
        return ("200 OK", Some("text/html; charset=utf-8"), body.into_bytes());
    }
    if let Some(rest) = path.strip_prefix("/big/") {
        let n: usize = rest.parse().unwrap_or(0);
        return ("200 OK", Some("text/plain"), vec![b'x'; n]);
    }
    match path {
        "/ok" => (
            "200 OK",
            Some("text/html"),
            b"<html><body><p>MOCK-OK-BODY alpha beta</p></body></html>".to_vec(),
        ),
        "/plain" => (
            "200 OK",
            Some("text/plain"),
            b"PLAIN < b AND c > d &amp; more".to_vec(),
        ),
        "/noctype" => (
            "200 OK",
            None,
            b"<html><body><p>NOCTYPE-BODY</p><script>evil()</script></body></html>".to_vec(),
        ),
        "/404" => ("404 Not Found", Some("text/html"), b"<html>nope</html>".to_vec()),
        "/500" => (
            "500 Server Error",
            Some("text/html"),
            b"<html>boom</html>".to_vec(),
        ),
        "/empty" => ("200 OK", Some("text/html"), vec![]),
        "/v1/chat/completions" | "/openai" => (
            "200 OK",
            Some("application/json"),
            br#"{"choices":[{"message":{"content":"SUMMARY-X: the mock summarizer answer."}}]}"#
                .to_vec(),
        ),
        "/ctjson" => (
            "200 OK",
            Some("application/json"),
            br#"{"k": "<b>value</b> &amp; more"}"#.to_vec(),
        ),
        _ => ("200 OK", Some("text/plain"), b"mock-root".to_vec()),
    }
}

// --------------------------------------------------------- faulty fetcher

/// Fetcher for pipeline-level tests: per-URL delay table, fail-at-N fault
/// injection, and outcome shaping by URL convention (`/404`/`/500` →
/// non-2xx `Http` outcome).
pub struct FaultyFetcher {
    delays: Mutex<HashMap<String, u64>>,
    fail_at: AtomicUsize,
    fail_always: AtomicBool,
    seq: AtomicUsize,
}

impl FaultyFetcher {
    pub fn new() -> Self {
        Self {
            delays: Mutex::new(HashMap::new()),
            fail_at: AtomicUsize::new(0),
            fail_always: AtomicBool::new(false),
            seq: AtomicUsize::new(0),
        }
    }

    pub fn with(self, url: &str, delay_ms: u64) -> Self {
        self.delays.lock().unwrap().insert(url.to_string(), delay_ms);
        self
    }

    /// Arm: the Nth fetch attempt (1-based) fails. `always` extends the
    /// failure to every attempt from N onward. 0 disarms.
    pub fn set_fail_at(&self, n: usize, always: bool) {
        self.seq.store(0, Ordering::SeqCst);
        self.fail_always.store(always, Ordering::SeqCst);
        self.fail_at.store(n, Ordering::SeqCst);
    }
}

impl Fetcher for FaultyFetcher {
    fn fetch<'a>(
        &'a self,
        job: &'a Job,
    ) -> Pin<Box<dyn Future<Output = FetchOutcome> + Send + 'a>> {
        Box::pin(async move {
            // Copy out of the delay table before awaiting — a held
            // MutexGuard across an await point would make the future
            // non-Send.
            let delay = self.delays.lock().unwrap().get(&job.url).copied();
            if let Some(d) = delay {
                tokio::time::sleep(Duration::from_millis(d)).await;
            }
            let s = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
            let at = self.fail_at.load(Ordering::SeqCst);
            let fails = at > 0
                && if self.fail_always.load(Ordering::SeqCst) {
                    s >= at
                } else {
                    s == at
                };
            if fails {
                FetchOutcome::Error {
                    message: "injected fetch failure".into(),
                }
            } else if job.url.contains("/err") {
                FetchOutcome::Error {
                    message: "url-convention error".into(),
                }
            } else if job.url.contains("/404") || job.url.contains("/500") {
                FetchOutcome::Http {
                    http_status: if job.url.contains("/404") { 404 } else { 500 },
                    bytes: job.url.len() as u64,
                }
            } else {
                FetchOutcome::Ok {
                    http_status: 200,
                    bytes: job.url.len() as u64,
                    text: format!("BODY of {} ({})", job.id, job.url),
                }
            }
        })
    }
}

// ------------------------------------------------------------- helpers

pub fn make_pipe<F: mpsc_mcp::pipeline::Fetcher + 'static>(
    f: F,
    workers: usize,
    ring_cap: usize,
    store: Option<Arc<Store>>,
    summarizer: Option<Arc<Summarizer>>,
) -> Arc<Pipeline<F>> {
    Pipeline::new(
        PipelineConfig {
            workers,
            ring_cap,
            preview_chars: 200,
            // First id minted; main.rs computes max+1 on restart, tests
            // start fresh (historical first-id-0 semantics).
            job_id_seed: 0,
        },
        f,
        store,
        summarizer,
    )
}

/// Fresh SQLite offload store in TEMP, tagged per test.
pub fn temp_store(tag: &str) -> Arc<Store> {
    let path = std::env::temp_dir().join(format!("mpsc-mcp-test-{tag}-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    Store::open(&path).unwrap()
}

pub fn dead_summarizer() -> Arc<Summarizer> {
    // Port 1: nothing listens → connect refused → summarize() → None →
    // plain-digest fallback path.
    Arc::new(Summarizer::new(
        "http://127.0.0.1:1",
        "dead-model",
        200,
        2,
        "mpsc-mcp-test",
    ))
}

// ---------------------------------------------------------- stdio driver

/// Drives the real binary over stdio JSON-RPC (the transport Strata's
/// harness speaks). stderr is captured so hygiene tests can assert logs
/// go to stderr, not stdout.
pub struct McpDriver {
    pub child: Child,
    stdin: tokio::process::ChildStdin,
    reader: BufReader<tokio::process::ChildStdout>,
    next_id: i64,
    log: Arc<Mutex<Vec<String>>>,
    /// Id-less push frames (notifications/message) that `read_response`
    /// skipped while waiting for a response — the logLevel-gated
    /// true-push path (§4.6).
    notifs: Arc<Mutex<Vec<Value>>>,
}

impl McpDriver {
    pub async fn spawn(db_path: &std::path::Path, extra_env: &[(&str, &str)]) -> Self {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_mpsc-mcp"));
        cmd.env("BP_DB", db_path)
            .env("BP_WORKERS", "4")
            .env("BP_PREVIEW_CHARS", "400")
            .env("BP_FETCH_TIMEOUT_S", "20");
        for (k, v) in extra_env {
            cmd.env(k, v);
        }
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = cmd.spawn().expect("spawn mpsc-mcp");
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let stderr = child.stderr.take().unwrap();
        let log = Arc::new(Mutex::new(Vec::<String>::new()));
        let log2 = Arc::clone(&log);
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(l)) = lines.next_line().await {
                log2.lock().unwrap().push(l);
            }
        });
        Self {
            child,
            stdin,
            reader: BufReader::new(stdout),
            next_id: 1,
            log,
            notifs: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn stderr_lines(&self) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }

    /// The id the next request will carry — for a `notifications/cancelled`
    /// that names an in-flight request (§4.5 test shape).
    pub fn peek_id(&self) -> i64 {
        self.next_id
    }

    /// Take the recorded id-less push frames since the last drain.
    pub fn drain_notifications(&mut self) -> Vec<Value> {
        let mut g = self.notifs.lock().unwrap();
        std::mem::take(&mut *g)
    }

    /// Write one frame; no read.
    pub async fn send_raw(&mut self, frame: &str) {
        self.stdin.write_all(frame.as_bytes()).await.unwrap();
        self.stdin.write_all(b"\n").await.unwrap();
        self.stdin.flush().await.unwrap();
    }

    /// Send a request carrying the next id; returns the id (no read).
    /// Pair with `send_raw` (e.g. a cancel notification) + `read_response`
    /// to interleave frames while a request is in flight.
    pub async fn send_request(&mut self, method: &str, params: Value) -> i64 {
        let id = self.next_id;
        self.next_id += 1;
        let req = serde_json::json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        self.send_raw(&serde_json::to_string(&req).unwrap()).await;
        id
    }

    /// Write one raw frame, then read frames until one carries an `id` —
    /// skipping the id-less true-push `notifications/message` frames the
    /// notifier interleaves on stdout (recording them in `notifs`) — and
    /// parse + return that frame.
    pub async fn raw(&mut self, frame: &str) -> Value {
        self.send_raw(frame).await;
        self.read_response().await
    }

    /// Read frames until one carries an `id` (parse-error responses carry
    /// `"id": null`, which counts); id-less frames with a `method` are
    /// recorded as push notifications.
    pub async fn read_response(&mut self) -> Value {
        loop {
            let mut line = String::new();
            let n = tokio::time::timeout(Duration::from_secs(45), self.reader.read_line(&mut line))
                .await
                .expect("read timeout")
                .expect("read error");
            assert!(n > 1, "empty response line");
            let v: Value = serde_json::from_str(line.trim())
                .unwrap_or_else(|e| panic!("bad response JSON ({e}): {line}"));
            // A response carries `id` (possibly null on a parse error); a
            // true-push notification carries `method` and no `id`. Skip the
            // latter (recording it) until this frame's response arrives.
            if v.get("id").is_some() {
                return v;
            }
            if v.get("method").is_some() {
                self.notifs.lock().unwrap().push(v);
            }
        }
    }

    /// Request with a fresh id; asserts the id echo. Returns the full
    /// response frame (error frames included).
    pub async fn call(&mut self, method: &str, params: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        let req = serde_json::json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        let resp = self.raw(&serde_json::to_string(&req).unwrap()).await;
        assert_eq!(
            resp.get("id").and_then(|v| v.as_i64()),
            Some(id),
            "id echo mismatch for {method}: {resp}"
        );
        resp
    }

    /// tools/call happy path → parsed JSON from the text content.
    pub async fn tool(&mut self, name: &str, args: Value) -> Value {
        let resp = self
            .call("tools/call", serde_json::json!({ "name": name, "arguments": args }))
            .await;
        assert!(
            resp.get("error").is_none(),
            "jsonrpc error for tool {name}: {resp}"
        );
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        serde_json::from_str(text)
            .unwrap_or_else(|e| panic!("tool {name} text not JSON ({e}): {text}"))
    }

    /// tools/call → (isError flag, text content).
    pub async fn tool_full(&mut self, name: &str, args: Value) -> (bool, String) {
        let resp = self
            .call("tools/call", serde_json::json!({ "name": name, "arguments": args }))
            .await;
        let is_error = resp["result"]["isError"].as_bool().unwrap_or(false);
        let text = resp["result"]["content"][0]["text"].as_str().unwrap().to_string();
        (is_error, text)
    }

    /// Notification (no id) — nothing comes back.
    pub async fn notify(&mut self, method: &str, params: Value) {
        let req = serde_json::json!({ "jsonrpc": "2.0", "method": method, "params": params });
        self.stdin.write_all(serde_json::to_string(&req).unwrap().as_bytes()).await.unwrap();
        self.stdin.write_all(b"\n").await.unwrap();
        self.stdin.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    pub async fn shutdown(mut self) {
        drop(self.stdin);
        let _ = tokio::time::timeout(Duration::from_secs(10), self.child.wait()).await;
    }
}