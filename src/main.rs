//! mpsc-mcp — Decoupled MPSC backpressure pipeline for local LLM chat
//! agents, served as a stdio MCP server (JSON-RPC 2.0, newline-delimited).
//!
//! Transport contract (same shape Strata's harness expects — see
//! `custom-tools-mcp.mjs`):
//!   initialize / notifications\/initialized / ping / tools\/list / tools\/call
//! stdout carries protocol only; every diagnostic goes to stderr
//! (spec 01, Constraint 1).
//!
//! Dual era (proposal 03, §4): the server speaks both the 2025 wire and
//! the 2026-07-28 revision. `_meta.io.modelcontextprotocol/protocolVersion`
//! on any request is validated against `SUPPORTED_VERSIONS` (unknown →
//! -32022 with `data.supported` / `data.requested`); `initialize`
//! negotiates instead of echoing (unknown → the 2024-11-05 floor);
//! `server/discover` advertises the supported set + capabilities; every
//! result carries `resultType: "complete"` and `tools/list` carries
//! `ttlMs` + `cacheScope` on both legs. `notifications/cancelled` aborts
//! an in-flight poll cooperatively (§4.5). Heartbeat push frames
//! (`notifications/message`) are gated on the client declaring
//! `_meta.../logLevel` once the modern leg is seen (§4.6, SEP-2577); the
//! poll-field heartbeats always carry them.
//!
//! Tools:
//!   enqueue_downloads(urls, task_prompt?, workers?, queue_id?, on_error?,
//!                     max_depth?, max_children?, tripwire_errors?, dedupe?)
//!                                                      → queue + size pool + arm the crawl
//!   enqueue_tree(items[], on_error?, max_depth?, max_children?, tripwire_errors?)
//!                                                      → generator-driven crawl (runner-driven)
//!   poll_completed(max_items?, wait_ms?)   → single-reader ring drain
//!   poll_until(when?, errors_at_least?, max_items?, wait_ms?) → condition-based wake
//!   cancel_queue(reason?)                  → early-exit steering
//!   pause_queue(reason?) / resume_queue    → suspend / resume in place
//!   get_payload(job_id, max_chars?)        → full offloaded text from SQLite
//!
//! Tasks (§5): when a request declares the tasks capability
//! (`_meta.../clientCapabilities.tasks` or `extensions` with
//! `io.modelcontextprotocol/tasks`), the enqueue tools return a task
//! handle — `resultType: "task"` + the nested `Task` object + the report
//! fields — backed by a monitor task that maps generation state onto
//! task status. Protocol methods: `tasks/get`, `tasks/list`,
//! `tasks/result`, `tasks/cancel`, `tasks/update` (the proposal's
//! resume/cancel superset action).

// Modules (fetch, pipeline, store, tasks) and the logln! macro live in
// lib.rs so integration tests can drive the pipeline in-process; main.rs
// is the stdio transport only.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Map, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

use mpsc_mcp::fetch::{HttpConfig, HttpFetcher, Summarizer};
use mpsc_mcp::logln;
use mpsc_mcp::pipeline::{
    now_ms, Heartbeat, Pipeline, PipelineConfig, PollCondition, PollReport,
};
use mpsc_mcp::store::Store;
use mpsc_mcp::tasks::{self, TaskRecord, TaskStatus};
use mpsc_mcp::tree::{CrawlBudget, ChildItem, ErrorPolicy};
use mpsc_mcp::wire;

/// Capacity of the true-push notifier channel. Heartbeats are mirrored onto it
/// fire-and-forget (try_send); the stdio loop drains it as fast as it writes,
/// so this only bounds a burst. The Heartbeat buffer (256) remains the durable
/// copy the poll-field drains.
const NOTIFY_CAP: usize = 64;

/// Capacity of the stdin→handler frame channel. The reader task never
/// blocks on the handler (it only parks here when the handler lags a
/// full backlog), so this bounds request bursts, not throughput.
const FRAME_CAP: usize = 256;

// ------------------------------------------------------- dual-era (§4)

/// Protocol versions this server speaks, newest first. `initialize`
/// echoes a requested version only when it is in this set; anything
/// else falls back to [`FALLBACK_VERSION`] (the pre-2.0 wire floor).
const SUPPORTED_VERSIONS: [&str; 6] = [
    "2026-07-28",
    "2025-11-25",
    "2025-06-18",
    "2025-03-26",
    "2024-11-05",
    "2024-10-07",
];

/// The negotiation fallback (proposal §4.1).
const FALLBACK_VERSION: &str = "2024-11-05";

/// First version of the modern (2026) leg — the point at which the
/// logLevel gate opens (§4.6).
const FIRST_MODERN: &str = "2026-07-28";

/// `_meta` keys (SDK core/auth bundle, verified).
const META_VERSION_KEY: &str = "io.modelcontextprotocol/protocolVersion";
const META_CLIENT_CAPS_KEY: &str = "io.modelcontextprotocol/clientCapabilities";
const META_LOG_LEVEL_KEY: &str = "io.modelcontextprotocol/logLevel";
const META_SERVER_INFO_KEY: &str = "io.modelcontextprotocol/serverInfo";

/// The tasks extension key (the 2026 leg has no `capabilities.tasks` —
/// tasks ride `extensions`).
const TASKS_EXTENSION_KEY: &str = "io.modelcontextprotocol/tasks";

/// JSON-RPC error code for an unsupported requested version (SDK
/// `ProtocolErrorCode` -32022), with `data: {supported, requested}`.
const ERR_UNSUPPORTED_VERSION: i64 = -32022;

// ------------------------------------------------------------------ config

struct Config {
    workers: usize,
    ring_cap: usize,
    fetch_timeout: Duration,
    preview_chars: usize,
    max_body_bytes: u64,
    user_agent: String,
    db_path: PathBuf,
    summarizer_url: Option<String>,
    summarizer_model: String,
    summary_slots: usize,
    summary_tokens: u32,
    payload_chars: usize,
}

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn env_str(key: &str, default: &str) -> String {
    std::env::var(key)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| default.to_string())
}

impl Config {
    fn from_env() -> Self {
        let db_path = std::env::var("BP_DB")
            .map(PathBuf::from)
            .unwrap_or_else(|_| {
                let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("mpsc-mcp.exe"));
                exe.parent()
                    .unwrap_or(std::path::Path::new("."))
                    .join("payloads.db")
            });
        Self {
            workers: env_usize("BP_WORKERS", 16),
            ring_cap: env_usize("BP_RING_CAP", 32),
            fetch_timeout: Duration::from_secs(env_u64("BP_FETCH_TIMEOUT_S", 15)),
            preview_chars: env_usize("BP_PREVIEW_CHARS", 1200),
            max_body_bytes: env_u64("BP_MAX_BODY_BYTES", 8 * 1024 * 1024),
            user_agent: env_str("BP_USER_AGENT", "mpsc-backpressure-mcp/0.3"),
            db_path,
            summarizer_url: std::env::var("BP_SUMMARIZER_URL").ok(),
            summarizer_model: env_str("BP_SUMMARIZER_MODEL", "qwen2.5-3b-instruct-q4_k_m"),
            summary_slots: env_usize("BP_SUMMARY_SLOTS", 2),
            summary_tokens: env_u64("BP_SUMMARY_TOKENS", 320) as u32,
            payload_chars: env_usize("BP_PAYLOAD_CHARS", 24_000),
        }
    }
}

// ----------------------------------------------------------------- server

/// The stdio server's per-connection state: the pipeline, the payload
/// store, and the two dual-era flags the logLevel gate reads.
struct Server {
    pipe: Arc<Pipeline<HttpFetcher>>,
    store: Option<Arc<Store>>,
    /// Default `max_chars` for get_payload (BP_PAYLOAD_CHARS).
    payload_chars: usize,
    /// Set once any request has arrived with `_meta.../protocolVersion`
    /// ≥ 2026-07-28 (the modern leg): the logLevel gate opens (§4.6).
    modern_seen: AtomicBool,
    /// Set once any request has arrived declaring `_meta.../logLevel`
    /// (SEP-2577): the client wants push frames even on the modern leg.
    log_level_seen: AtomicBool,
    /// Set once a handshake (`initialize` or `server/discover`) declares
    /// the tasks capability — top-level `extensions`, `capabilities.tasks`,
    /// or the `_meta` clientCapabilities leg. A 2026-07-28 client (e.g.
    /// Strata 0.2.49) declares tasks once at discover and rides only
    /// `progressToken` on later requests; without this latch its enqueue
    /// calls would silently fall back to the bare report.
    client_tasks_seen: AtomicBool,
}

impl Server {
    fn server_info(&self) -> Value {
        json!({ "name": "mpsc-backpressure", "title": "MPSC Backpressure Pipeline", "version": "0.3.0" })
    }

    /// Capabilities advertised by `initialize` and `server/discover`:
    /// tools plus the tasks extension (the 2026 leg has no
    /// `capabilities.tasks` key — tasks ride `extensions`).
    fn capabilities(&self) -> Value {
        json!({
            "tools": { "listChanged": false },
            "extensions": { TASKS_EXTENSION_KEY: {} },
        })
    }

    /// §4.1/§4.2: validate the per-request `_meta.../protocolVersion`
    /// and note the era flags. Unknown version → the -32022 error body
    /// (`data: {supported, requested}`).
    fn note_meta(&self, params: &Value) -> Result<(), Value> {
        let Some(meta) = params.get("_meta").and_then(|m| m.as_object()) else {
            return Ok(());
        };
        if let Some(v) = meta.get(META_VERSION_KEY).and_then(|v| v.as_str()) {
            if !SUPPORTED_VERSIONS.contains(&v) {
                logln!("unsupported protocol version requested: {v}");
                return Err(json!({
                    "code": ERR_UNSUPPORTED_VERSION,
                    "message": "Unsupported protocol version",
                    "data": { "supported": SUPPORTED_VERSIONS, "requested": v },
                }));
            }
            if v >= FIRST_MODERN {
                self.modern_seen.store(true, Ordering::SeqCst);
            }
        }
        if meta.contains_key(META_LOG_LEVEL_KEY) {
            self.log_level_seen.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    /// §4.6 (SEP-2577): emit `notifications/message` heartbeat frames
    /// while the client is on the legacy leg, or on the modern leg once
    /// it has declared `logLevel` (absent → the server MUST NOT send).
    /// The poll-field heartbeats are unaffected either way.
    fn notify_gate_open(&self) -> bool {
        !self.modern_seen.load(Ordering::SeqCst) || self.log_level_seen.load(Ordering::SeqCst)
    }

    /// Handshake latch: note a tasks declaration arriving in an
    /// `initialize` / `server/discover` params body. Strata-style 2026
    /// clients declare once (`extensions` or `capabilities.tasks` at the
    /// top level) and never repeat it per request; per-request
    /// `_meta.clientCapabilities` keeps working via `wants_tasks`.
    fn note_client_decls(&self, params: &Value) {
        if wants_tasks(params)
            || params
                .get("extensions")
                .and_then(|e| e.get(TASKS_EXTENSION_KEY))
                .is_some()
            || params.get("capabilities").and_then(|c| c.get("tasks")).is_some()
        {
            self.client_tasks_seen.store(true, Ordering::SeqCst);
        }
    }

    /// Dispatch one parsed frame. `None` = id-less (notification): the
    /// reader task already fast-pathed `notifications/cancelled`, so
    /// this just logs the unknown and swallows the rest.
    async fn handle(&self, msg: &Value) -> Option<Value> {
        let method = msg.get("method").and_then(|v| v.as_str()).unwrap_or("");
        let id = msg.get("id").cloned();
        if id.is_none() {
            if method != "notifications/initialized" && !method.starts_with("notifications/") {
                logln!("message without id: {method}");
            }
            return None;
        }
        let id = id.unwrap();
        // Numeric form for the request-scope cancel matching (§4.5):
        // cancelled_request_id is an i64; string ids never match, which
        // is the right degradation (no cancel, no harm).
        let id_num = id.as_i64().unwrap_or(i64::MIN);
        let params = msg.get("params").cloned().unwrap_or(json!({}));

        // --- dual-era version gate (§4.1/§4.2) ---
        if let Err(err) = self.note_meta(&params) {
            return Some(json!({ "jsonrpc": "2.0", "id": id, "error": err }));
        }

        let result = match method {
            "initialize" => {
                self.note_client_decls(&params);
                // Negotiate, don't echo (§4.1): a supported version
                // echoes back; anything else falls back to the wire
                // floor. resultType rides the 2026 envelope.
                let requested = params
                    .get("protocolVersion")
                    .and_then(|v| v.as_str())
                    .unwrap_or(FALLBACK_VERSION);
                let negotiated = if SUPPORTED_VERSIONS.contains(&requested) {
                    requested
                } else {
                    FALLBACK_VERSION
                };
                if requested != negotiated {
                    logln!("initialize: unknown version {requested} — falling back to {negotiated}");
                }
                json!({
                    "protocolVersion": negotiated,
                    "capabilities": self.capabilities(),
                    "serverInfo": self.server_info(),
                    "resultType": "complete",
                })
            }
            "server/discover" => {
                self.note_client_decls(&params);
                // The 2026 leg's cold-start probe (SDK rev2026
                // registry): supported versions + capabilities +
                // serverInfo, with the DiscoverResult cache fields.
                // Tasks ride the result's top-level `extensions` too —
                // that is where a 2026-07-28 client probes first
                // (Strata's negotiateMcpConnection reads
                // result.extensions / capabilities.tasks).
                json!({
                    "supportedVersions": SUPPORTED_VERSIONS,
                    "capabilities": self.capabilities(),
                    "serverInfo": self.server_info(),
                    "extensions": { TASKS_EXTENSION_KEY: {} },
                    "ttlMs": 0,
                    "cacheScope": "private",
                    "resultType": "complete",
                })
            }
            "ping" => json!({ "resultType": "complete" }),
            "tools/list" => {
                // ttlMs/cacheScope ride both legs (the 2026 schema
                // requires them; the 2025 schema is loose).
                json!({
                    "tools": tool_defs(),
                    "ttlMs": 0,
                    "cacheScope": "private",
                    "resultType": "complete",
                })
            }
            "tools/call" => {
                let name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
                let args = params.get("arguments").cloned().unwrap_or(json!({}));
                logln!("tools/call {name}");
                let mut result = self.call_tool(id_num, name, &args, &params).await;
                // §4.1: a 2026-revision client MUST find `resultType` on
                // every tools/call result — its absent-means-complete
                // bridge only covers earlier revisions. `start_task`
                // already stamps "task"; everything else rides "complete".
                // The legacy leg stays byte-identical: the latch is set
                // by a modern `_meta` protocolVersion on any request.
                if self.modern_seen.load(Ordering::SeqCst) {
                    if let Value::Object(m) = &mut result {
                        m.entry("resultType".to_string()).or_insert(json!("complete"));
                    }
                }
                result
            }
            "tasks/get" | "tasks/list" | "tasks/result" | "tasks/cancel" | "tasks/update" => {
                logln!("{method}");
                match self.tasks_method(method, &params).await {
                    Ok(v) => v,
                    Err(e) => {
                        return Some(json!({ "jsonrpc": "2.0", "id": id, "error": e }));
                    }
                }
            }
            other => {
                return Some(json!({
                    "jsonrpc": "2.0", "id": id,
                    "error": { "code": -32601, "message": format!("Method not found: {other}") }
                }));
            }
        };

        Some(json!({ "jsonrpc": "2.0", "id": id, "result": result }))
    }

    // ----------------------------------------------------------- tools

    async fn call_tool(&self, id: i64, name: &str, args: &Value, params: &Value) -> Value {
        match name {
            "enqueue_downloads" => {
                let urls: Vec<String> = args
                    .get("urls")
                    .and_then(|v| v.as_array())
                    .map(|a| a.iter().filter_map(|v| v.as_str()).map(String::from).collect())
                    .unwrap_or_default();
                if urls.is_empty() {
                    return tool_error("urls: expected a non-empty array of strings");
                }
                let task_prompt = args.get("task_prompt").and_then(|v| v.as_str()).map(String::from);
                let workers = args.get("workers").and_then(|v| v.as_u64()).map(|n| n as usize);
                // --- §6.2: queue_id tag (payloads.queue_id) -----------
                let queue_id = args
                    .get("queue_id")
                    .and_then(|v| v.as_str())
                    .map(String::from);
                self.pipe.set_queue_id(queue_id.clone());
                // --- §6 crawl params (orchestrator-driven expansion) --------
                // Any of these arms the crawl: the seen-set dedupes, the budget
                // bounds the expansion, and the error policy governs failures.
                let on_error = args.get("on_error").and_then(|v| v.as_str()).map(String::from);
                let max_depth = args.get("max_depth").and_then(|v| v.as_u64()).map(|n| n as usize);
                let max_children = args.get("max_children").and_then(|v| v.as_u64()).map(|n| n as usize);
                let dedupe = args.get("dedupe").and_then(|v| v.as_bool()).unwrap_or(false);
                if on_error.is_some() || max_depth.is_some() || max_children.is_some() || dedupe {
                    let policy = match on_error.as_deref() {
                        Some("fail_fast") => ErrorPolicy::FailFast,
                        Some("tripwire") => ErrorPolicy::Tripwire,
                        _ => ErrorPolicy::Continue,
                    };
                    let mut tripwire = args
                        .get("tripwire_errors")
                        .and_then(|v| v.as_u64())
                        .map(|n| n as usize);
                    if matches!(policy, ErrorPolicy::Tripwire) && tripwire.is_none() {
                        tripwire = Some(3); // sensible default threshold
                    }
                    self.pipe
                        .configure_crawl(
                            CrawlBudget { max_depth, max_children },
                            policy,
                            tripwire.unwrap_or(0),
                            dedupe,
                        )
                        .await;
                }
                let rep = self.pipe.enqueue_workers(urls, task_prompt, workers).await;
                // §5.1: a tasks-capable client gets the task handle
                // riding the CallToolResult (content stays intact); a
                // plain client gets the bare report, as before. The
                // handshake latch covers clients that declared tasks at
                // discover and ride only progressToken afterwards.
                let wire = json!(rep.wire());
                if wants_tasks(params) || self.client_tasks_seen.load(Ordering::SeqCst) {
                    self.start_task(wire, queue_id).await
                } else {
                    tool_text(wire)
                }
            }
            "enqueue_tree" => {
                // Runner-driven crawl expansion (spec §6.3/§6.5.4): hand the
                // pipeline a wave of children and let the crawl drain pull each
                // one, dedupe against the seen-set (DOI + URL), respect the
                // budget, and push survivors into the backlog. This is the
                // declared/headless path; the orchestrator-driven primary is
                // enqueue_downloads. spawn_crawl forces dedupe on. A vec
                // iterator already satisfies Generator (blanket impl), so the
                // wave is just `children.into_iter()`.
                let Some(items_val) = args.get("items").and_then(|v| v.as_array()) else {
                    return tool_error("items: expected an array of {url, doi?, depth?}");
                };
                let mut children: Vec<ChildItem> = Vec::new();
                for it in items_val {
                    let Some(url) = it.get("url").and_then(|v| v.as_str()) else {
                        continue;
                    };
                    let mut child = ChildItem::url(url);
                    if let Some(d) = it.get("doi").and_then(|v| v.as_str()) {
                        child = child.doi(d);
                    }
                    if let Some(d) = it.get("depth").and_then(|v| v.as_u64()) {
                        child = child.depth(d as usize);
                    }
                    children.push(child);
                }
                if children.is_empty() {
                    return tool_error("items: expected at least one {url} entry");
                }
                let budget = CrawlBudget {
                    max_depth: args.get("max_depth").and_then(|v| v.as_u64()).map(|n| n as usize),
                    max_children: args.get("max_children").and_then(|v| v.as_u64()).map(|n| n as usize),
                };
                let policy = match args.get("on_error").and_then(|v| v.as_str()) {
                    Some("fail_fast") => ErrorPolicy::FailFast,
                    Some("tripwire") => ErrorPolicy::Tripwire,
                    _ => ErrorPolicy::Continue,
                };
                let mut tripwire = args
                    .get("tripwire_errors")
                    .and_then(|v| v.as_u64())
                    .map(|n| n as usize);
                if matches!(policy, ErrorPolicy::Tripwire) && tripwire.is_none() {
                    tripwire = Some(3);
                }
                let (items, workers) = {
                    // spawn_crawl arms the crawl internally (configure_crawl
                    // + seen clear + budget reset) and returns the drain's
                    // join handle; the report carries the wave size.
                    let children_count = children.len();
                    let handle = self
                        .pipe
                        .spawn_crawl(children.into_iter(), budget, policy, tripwire.unwrap_or(0))
                        .await;
                    // Keep the handle reachable (a panicking drain surfaces
                    // on stderr via the join, not silently).
                    tokio::spawn(async move {
                        if let Err(e) = handle.await {
                            logln!("crawl drain panicked: {e}");
                        }
                    });
                    (children_count, self.pipe.counter_snapshot().live_workers)
                };
                let rep = json!({
                    "items": items,
                    "status": "crawling",
                    "workers": workers,
                    "dedupe": true,
                    "budget_children": budget.max_children,
                    "budget_depth": budget.max_depth,
                });
                if wants_tasks(params) || self.client_tasks_seen.load(Ordering::SeqCst) {
                    self.start_task(rep, None).await
                } else {
                    tool_text(rep)
                }
            }
            "poll_completed" => {
                let max_items = args
                    .get("max_items")
                    .and_then(|v| v.as_u64())
                    .map(|n| n as usize)
                    .unwrap_or(10);
                let wait_ms = args.get("wait_ms").and_then(|v| v.as_u64()).unwrap_or(500);
                // §4.5: a notifications/cancelled naming this request
                // aborts the wait cooperatively.
                let rep = self
                    .poll_with_cancel(id, self.pipe.poll(max_items, wait_ms))
                    .await;
                tool_text(json!(rep.wire()))
            }
            "poll_until" => {
                let max_items = args
                    .get("max_items")
                    .and_then(|v| v.as_u64())
                    .map(|n| n as usize)
                    .unwrap_or(10);
                let wait_ms = args.get("wait_ms").and_then(|v| v.as_u64()).unwrap_or(5000);
                let cond = match args.get("when").and_then(|v| v.as_str()) {
                    Some("errors") => PollCondition::ErrorsAtLeast(
                        args.get("errors_at_least")
                            .and_then(|v| v.as_u64())
                            .map(|n| n as usize)
                            .unwrap_or(1),
                    ),
                    Some("drained") => PollCondition::Drained,
                    _ => PollCondition::AnyItem,
                };
                let rep = self
                    .poll_with_cancel(id, self.pipe.poll_until(cond, max_items, wait_ms))
                    .await;
                tool_text(json!(rep.wire()))
            }
            "cancel_queue" => {
                let reason = args.get("reason").and_then(|v| v.as_str()).map(String::from);
                let rep = self.pipe.cancel(reason).await;
                tool_text(json!(rep.wire()))
            }
            "get_payload" => {
                let Some(job_id) = args.get("job_id").and_then(|v| v.as_i64()) else {
                    return tool_error("job_id: expected an integer");
                };
                let max_chars = args
                    .get("max_chars")
                    .and_then(|v| v.as_u64())
                    .map(|n| n as usize)
                    .unwrap_or(self.payload_chars);
                let Some(store) = self.store.clone() else {
                    return tool_error("no payload store configured (BP_DB)");
                };
                match store.get(job_id).await {
                    Ok(Some(p)) => {
                        let chars = p.text.chars().count();
                        let body: String = p.text.chars().take(max_chars).collect();
                        let mut out = json!({
                            "job_id": p.job_id,
                            "url": p.url,
                            "status": p.status,
                            "http_status": p.http_status,
                            "bytes": p.bytes,
                            "fetched_at_ms": p.fetched_at_ms,
                            "elapsed_ms": p.elapsed_ms,
                            "task_prompt": p.task_prompt,
                            "total_chars": chars,
                            "truncated": chars > max_chars,
                            "text": body,
                        });
                        if let Value::Object(ref mut m) = out {
                            m.insert(
                                "_meta".to_string(),
                                json!({ META_SERVER_INFO_KEY: self.server_info() }),
                            );
                        }
                        tool_text(out)
                    }
                    Ok(None) => tool_error(&format!("no payload for job_id {job_id}")),
                    Err(e) => tool_error(&format!("payload store read failed: {e}")),
                }
            }
            "pause_queue" => {
                let reason = args.get("reason").and_then(|v| v.as_str()).map(String::from);
                self.pipe.pause_with_reason(reason.clone());
                tool_text(json!({ "status": "paused", "paused": true, "reason": reason }))
            }
            "resume_queue" => {
                self.pipe.resume();
                tool_text(json!({ "status": "running", "paused": false }))
            }
            other => tool_error(&format!("unknown tool: {other}")),
        }
    }

    /// §4.5: run a poll-family future under the request-scope cancel
    /// notify. A `notifications/cancelled` frame naming this request id
    /// (the reader task stored it and fired the notify) aborts the wait
    /// cooperatively — the report comes back `cancelled: true` with the
    /// live queue state and nothing drained. A stale cancel (another
    /// request's) falls through to a non-blocking drain of whatever is
    /// buffered. Enable-before-lock discipline on the `Notified`.
    async fn poll_with_cancel<F>(&self, id: i64, fut: F) -> PollReport
    where
        F: std::future::Future<Output = PollReport>,
    {
        let pn = self.pipe.request_cancel_notify().notified();
        tokio::pin!(pn);
        pn.as_mut().enable();
        tokio::select! {
            rep = fut => rep,
            _ = &mut pn => {
                if self.pipe.cancelled_request_id().load(Ordering::SeqCst) == id {
                    let snap = self.pipe.counter_snapshot();
                    PollReport {
                        items: vec![],
                        drained: 0,
                        remaining_in_flight: snap.queued + snap.running,
                        buffered_in_ring: snap.buffered,
                        queued_in_backlog: snap.queued,
                        running: snap.running,
                        completed_total: snap.completed,
                        heartbeats: vec![],
                        cancelled: true,
                    }
                } else {
                    self.pipe.poll(10, 0).await
                }
            }
        }
    }

    // ------------------------------------------------------------ tasks

    /// §5.1: mint a task row for the generation just enqueued, spawn its
    /// monitor, and return the CallToolResult with the task handle
    /// riding alongside `content` — both families at once: the nested
    /// `task` object a 2025-era client reads (`CreateTaskResultSchema`)
    /// and the flat `resultType: "task"` a 2026-era client reads.
    async fn start_task(&self, base: Value, queue_id: Option<String>) -> Value {
        let Some(store) = self.store.clone() else {
            // No BP_DB: degrade to the plain report (no task rows).
            return tool_text(base);
        };
        let task_id = tasks::mint_task_id(Some(&store)).await;
        let snap = self.pipe.counter_snapshot();
        let now = now_ms();
        let rec = TaskRecord {
            task_id: task_id.clone(),
            queue_id: queue_id.unwrap_or_else(|| "default".to_string()),
            status: TaskStatus::Working,
            status_msg: Some(tasks::status_message(TaskStatus::Working, None, None, &snap)),
            counters_json: serde_json::to_string(&snap.wire()).unwrap_or_else(|_| "{}".to_string()),
            created_at_ms: now,
            updated_at_ms: now,
            ttl_ms: tasks::TASK_TTL_MS,
            result_json: None,
        };
        if let Err(e) = store.task_put(&rec).await {
            logln!("task_put failed task={task_id}: {e}");
        }
        tasks::spawn_task_monitor(Arc::clone(&self.pipe), store, task_id.clone());
        let mut out = match tool_text(base) {
            Value::Object(m) => m,
            _ => Map::new(),
        };
        out.insert("resultType".to_string(), json!("task"));
        out.insert("task".to_string(), wire::task_handle_json(&rec));
        out.insert("taskId".to_string(), json!(task_id));
        out.insert(
            "_meta".to_string(),
            json!({ META_SERVER_INFO_KEY: self.server_info() }),
        );
        Value::Object(out)
    }

    async fn tasks_method(&self, method: &str, params: &Value) -> Result<Value, Value> {
        let Some(store) = self.store.clone() else {
            return Err(err_jsonrpc(-32603, "tasks require a payload store (BP_DB)"));
        };
        let task_id = params
            .get("taskId")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        match method {
            "tasks/get" => {
                if task_id.is_empty() {
                    return Err(err_jsonrpc(-32602, "taskId: expected a string"));
                }
                let Some(rec) = store.task_get(task_id).await.ok().flatten() else {
                    return Err(err_jsonrpc(-32602, &format!("unknown task: {task_id}")));
                };
                let msgs = self.pipe.heartbeat_texts(20).await;
                Ok(wire::task_wire_json(&rec, &msgs))
            }
            "tasks/list" => {
                let recs = store
                    .task_list()
                    .await
                    .map_err(|e| err_jsonrpc(-32603, &format!("store read failed: {e}")))?;
                Ok(json!({
                    "resultType": "complete",
                    "tasks": recs.iter().map(|r| wire::task_wire_json(r, &[])).collect::<Vec<_>>(),
                    "_meta": { META_SERVER_INFO_KEY: self.server_info() },
                }))
            }
            "tasks/result" => {
                if task_id.is_empty() {
                    return Err(err_jsonrpc(-32602, "taskId: expected a string"));
                }
                let Some(rec) = store.task_get(task_id).await.ok().flatten() else {
                    return Err(err_jsonrpc(-32602, &format!("unknown task: {task_id}")));
                };
                // §5.4: the terminal result, CallToolResult-shaped.
                let Some(result_json) = rec.result_json.clone() else {
                    return Err(err_jsonrpc(
                        -32602,
                        &format!(
                            "task {task_id} has no result yet (status: {})",
                            rec.status.as_str()
                        ),
                    ));
                };
                let v: Value =
                    serde_json::from_str(&result_json).unwrap_or_else(|_| json!({ "raw": result_json.clone() }));
                Ok(json!({
                    "resultType": "complete",
                    "content": [ { "type": "text", "text": serde_json::to_string_pretty(&v).unwrap_or(result_json) } ],
                    "structuredContent": v,
                    "_meta": { META_SERVER_INFO_KEY: self.server_info() },
                }))
            }
            "tasks/cancel" => self.task_cancel(&store, task_id).await,
            "tasks/update" => {
                // The proposal's superset action (SEP-2663 inspiration):
                // resume a paused generation (input_required → working)
                // or cancel it.
                let action = params.get("action").and_then(|v| v.as_str()).unwrap_or("");
                match action {
                    "resume" => {
                        if task_id.is_empty() {
                            return Err(err_jsonrpc(-32602, "taskId: expected a string"));
                        }
                        let Some(rec) = store.task_get(task_id).await.ok().flatten() else {
                            return Err(err_jsonrpc(-32602, &format!("unknown task: {task_id}")));
                        };
                        if rec.status != TaskStatus::InputRequired {
                            return Err(err_jsonrpc(
                                -32602,
                                &format!(
                                    "task {task_id} is not waiting for input (status: {})",
                                    rec.status.as_str()
                                ),
                            ));
                        }
                        self.pipe.resume();
                        // Refresh the row now; the monitor confirms
                        // within a tick.
                        let snap = self.pipe.counter_snapshot();
                        let msg = tasks::status_message(TaskStatus::Working, None, None, &snap);
                        let _ = store
                            .task_update(
                                &task_id,
                                TaskStatus::Working.as_str(),
                                Some(&msg),
                                &serde_json::to_string(&snap.wire())
                                    .unwrap_or_else(|_| "{}".to_string()),
                                None,
                            )
                            .await;
                        let rec2 =
                            store.task_get(task_id).await.ok().flatten().unwrap_or(rec);
                        let msgs = self.pipe.heartbeat_texts(20).await;
                        Ok(wire::task_wire_json(&rec2, &msgs))
                    }
                    "cancel" => self.task_cancel(&store, task_id).await,
                    other => Err(err_jsonrpc(
                        -32602,
                        &format!("tasks/update: unknown action: {other} (expected resume|cancel)"),
                    )),
                }
            }
            _ => Err(err_jsonrpc(-32601, &format!("Method not found: {method}"))),
        }
    }

    /// `tasks/cancel`: cancel the live generation (cancel_queue's
    /// machinery) and write the terminal row + result directly, so the
    /// wire shape is right even before the monitor's next tick. A task
    /// already terminal → -32602 (nothing to cancel).
    async fn task_cancel(&self, store: &Arc<Store>, task_id: &str) -> Result<Value, Value> {
        if task_id.is_empty() {
            return Err(err_jsonrpc(-32602, "taskId: expected a string"));
        }
        let Some(rec) = store.task_get(task_id).await.ok().flatten() else {
            return Err(err_jsonrpc(-32602, &format!("unknown task: {task_id}")));
        };
        if rec.status.is_terminal() {
            return Err(err_jsonrpc(
                -32602,
                &format!("task {task_id} is already {} — nothing to cancel", rec.status.as_str()),
            ));
        }
        self.pipe
            .cancel(Some(format!("tasks/cancel {task_id}")))
            .await;
        let snap = self.pipe.counter_snapshot();
        let msg = tasks::status_message(TaskStatus::Cancelled, None, None, &snap);
        let result = wire::build_result(TaskStatus::Cancelled, &snap).to_string();
        let _ = store
            .task_update(
                &task_id,
                TaskStatus::Cancelled.as_str(),
                Some(&msg),
                &serde_json::to_string(&snap.wire()).unwrap_or_else(|_| "{}".to_string()),
                Some(&result),
            )
            .await;
        let rec2 = store.task_get(task_id).await.ok().flatten().unwrap_or(rec);
        let msgs = self.pipe.heartbeat_texts(20).await;
        Ok(wire::task_wire_json(&rec2, &msgs))
    }
}

/// §5.1: does this request declare the tasks capability? Either leg:
/// `_meta.../clientCapabilities.tasks` (2025) or
/// `extensions["io.modelcontextprotocol/tasks"]` (2026).
fn wants_tasks(params: &Value) -> bool {
    let Some(cc) = params
        .get("_meta")
        .and_then(|m| m.get(META_CLIENT_CAPS_KEY))
    else {
        return false;
    };
    cc.get("tasks").is_some()
        || cc
            .get("extensions")
            .and_then(|e| e.get(TASKS_EXTENSION_KEY))
            .is_some()
}

fn err_jsonrpc(code: i64, message: &str) -> Value {
    json!({ "code": code, "message": message })
}

// ------------------------------------------------------------------ main

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cfg = Config::from_env();

    // --- store (BP_DB, or the exe-relative default; failure degrades
    // to digests-only) -----------------------------------------------
    let store: Option<Arc<Store>> = match Store::open(&cfg.db_path) {
        Ok(s) => {
            logln!("payload store: {}", cfg.db_path.display());
            Some(s)
        }
        Err(e) => {
            logln!(
                "WARNING: sqlite open failed ({e}): {} — payloads not offloaded",
                cfg.db_path.display()
            );
            None
        }
    };

    // --- §6.2 job-id seed: a restart must not re-mint persisted ids --
    let job_seed: i64 = match &store {
        Some(s) => s.max_job_id().await.ok().flatten().map_or(0, |m| m + 1),
        None => 0,
    };

    // --- §5.3 interrupted tasks: a task the monitor was driving when
    // the process died never reaches a terminal state by itself.
    if let Some(s) = &store {
        match s.mark_interrupted().await {
            Ok(n) if n > 0 => logln!("{n} task(s) marked failed — interrupted by restart"),
            Ok(_) => {}
            Err(e) => logln!("mark_interrupted failed: {e}"),
        }
    }

    // --- summarizer (optional) ---------------------------------------
    let summarizer = match &cfg.summarizer_url {
        Some(url) => {
            let s = Summarizer::new(
                url.as_str(),
                cfg.summarizer_model.as_str(),
                cfg.summary_tokens,
                cfg.summary_slots,
                cfg.user_agent.as_str(),
            );
            logln!(
                "summarizer: {url} (model {model}, {slots} slots, {tok} tokens)",
                model = cfg.summarizer_model,
                slots = cfg.summary_slots,
                tok = cfg.summary_tokens,
            );
            Some(Arc::new(s))
        }
        None => None,
    };

    // --- fetcher + pipeline ------------------------------------------
    let fetcher = HttpFetcher::new(HttpConfig {
        timeout: cfg.fetch_timeout,
        user_agent: cfg.user_agent.clone(),
        max_body_bytes: cfg.max_body_bytes,
        pool_max_idle_per_host: cfg.workers,
    });
    let pipe = Pipeline::new(
        PipelineConfig {
            workers: cfg.workers,
            ring_cap: cfg.ring_cap,
            preview_chars: cfg.preview_chars,
            job_id_seed: job_seed,
        },
        fetcher,
        store.clone(),
        summarizer,
    );
    logln!(
        "mpsc-mcp ready: pipeline workers={} ring_cap={} preview_chars={} job_seed={}",
        cfg.workers,
        cfg.ring_cap,
        cfg.preview_chars,
        job_seed,
    );

    // --- true-push notifier: heartbeats mirror onto a channel; the
    // stdio loop emits them as notifications/message frames. -----------
    let (notify_tx, mut notify_rx) = mpsc::channel::<Heartbeat>(NOTIFY_CAP);
    pipe.set_notify_tx(notify_tx);

    let server = Server {
        pipe: Arc::clone(&pipe),
        store: store.clone(),
        payload_chars: cfg.payload_chars,
        modern_seen: AtomicBool::new(false),
        log_level_seen: AtomicBool::new(false),
        client_tasks_seen: AtomicBool::new(false),
    };

    // --- reader task: stdin lines → frame channel. The fast path
    // intercepts id-less `notifications/cancelled` frames (proposal
    // §4.5): store the requested id and fire the cancel notify so an
    // in-flight poll aborts cooperatively; the frame still rides the
    // channel so handle() sees it (id-less → None, logged).
    let (frame_tx, mut frame_rx) = mpsc::channel::<String>(FRAME_CAP);
    {
        let pipe_reader = Arc::clone(&pipe);
        tokio::spawn(async move {
            let mut lines = BufReader::new(tokio::io::stdin()).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if line.trim().is_empty() {
                    continue;
                }
                if line.contains("notifications/cancelled") {
                    if let Ok(v) = serde_json::from_str::<Value>(line.trim()) {
                        let is_cancel = v.get("id").is_none()
                            && v.get("method").and_then(|m| m.as_str())
                                == Some("notifications/cancelled");
                        if is_cancel {
                            if let Some(rid) =
                                v.pointer("/params/requestId").and_then(|v| v.as_i64())
                            {
                                pipe_reader
                                    .cancelled_request_id()
                                    .store(rid, Ordering::SeqCst);
                                pipe_reader.request_cancel_notify().notify_waiters();
                            }
                        }
                    }
                }
                if frame_tx.send(line).await.is_err() {
                    break; // handler gone (shouldn't happen; stdin EOF next)
                }
            }
            // stdin EOF: frame_tx drops → the handler loop ends.
        });
    }

    // --- handler loop ------------------------------------------------
    let mut stdout = tokio::io::stdout();
    loop {
        tokio::select! {
            maybe_frame = frame_rx.recv() => {
                let Some(line) = maybe_frame else {
                    logln!("stdin closed — shutting down");
                    break;
                };
                let trimmed = line.trim();
                let msg: Value = match serde_json::from_str(trimmed) {
                    Ok(v) => v,
                    Err(e) => {
                        logln!("bad JSON frame: {e}");
                        write_frame(
                            &mut stdout,
                            &json!({
                                "jsonrpc": "2.0", "id": null,
                                "error": { "code": -32700, "message": "parse error" }
                            }),
                        )
                        .await?;
                        continue;
                    }
                };
                if let Some(resp) = server.handle(&msg).await {
                    write_frame(&mut stdout, &resp).await?;
                }
            }
            hb = notify_rx.recv() => {
                match hb {
                    Some(hb) => {
                        // §4.6 logLevel gate: a modern client that never
                        // declared logLevel gets no notifications/message
                        // frames (SEP-2577: absent → server MUST NOT
                        // send); the poll-field heartbeats still carry
                        // them. Legacy clients keep the push path.
                        if server.notify_gate_open() {
                            write_frame(&mut stdout, &heartbeat_notification(&hb)).await?;
                        }
                    }
                    None => {
                        logln!("notification channel closed");
                        break;
                    }
                }
            }
        }
    }

    Ok(())
}

// ------------------------------------------------------------- helpers

async fn write_frame<W>(w: &mut W, value: &Value) -> anyhow::Result<()>
where
    W: AsyncWriteExt + Unpin,
{
    let mut line = serde_json::to_string(value)?;
    line.push('\n');
    w.write_all(line.as_bytes()).await?;
    w.flush().await?;
    Ok(())
}

/// Wrap a heartbeat as a `notifications/message` frame (true-push
/// observability — the poll-field `heartbeats` remain the durable path).
fn heartbeat_notification(hb: &Heartbeat) -> Value {
    json!({
        "jsonrpc": "2.0",
        "method": "notifications/message",
        "params": {
            "level": "info",
            "logger": "mpsc-mcp",
            "data": hb,
        }
    })
}

// ---------------------------------------------------------- tool results

fn tool_text(value: Value) -> Value {
    json!({ "content": [ { "type": "text", "text": serde_json::to_string_pretty(&value).unwrap_or_else(|_| value.to_string()) } ] })
}

fn tool_error(text: &str) -> Value {
    json!({ "content": [ { "type": "text", "text": text } ], "isError": true })
}

// ----------------------------------------------------------- tool defs

fn tool_defs() -> Vec<Value> {
    vec![
        json!({
            "name": "enqueue_downloads",
            "description": "Queue URLs for background fetch. Returns immediately ({queued, status: \"running\"}) — a bounded pool of worker tasks fetches them in parallel and publishes compact results to a bounded ring buffer that poll_completed drains. Results arrive OUT OF ORDER: a worker that finishes job #3 immediately claims job #11, so fast jobs never wait on slow ones. Optional task_prompt steers per-job summarization when a summarizer is configured. When the ring fills, producers park until the reader drains (backpressure). Call again to add to a running queue. Optional §6 crawl params arm the dynamic task tree: on_error / max_depth / max_children / tripwire_errors set the error policy and budget; dedupe turns on the per-crawl seen-set (DOI + URL) so re-enqueued citations don't re-fetch. queue_id (§6.2) tags the generation's payload rows. When the client declares the tasks capability, the result also carries a task handle (resultType \"task\" + the Task object).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "urls": { "type": "array", "items": { "type": "string" }, "description": "URLs to fetch (any count; the pool bounds concurrency, not the queue)." },
                    "workers": { "type": "integer", "minimum": 1, "description": "Pool size for the generation this enqueue spawns (default: BP_WORKERS env). More → extra worker tasks spawn immediately; fewer → surplus workers retire after their current job. EnqueueReport.workers reports the effective pool size." },
                    "task_prompt": { "type": "string", "description": "Optional steering text for worker-level summarization (what the orchestrator cares about)." },
                    "queue_id": { "type": "string", "description": "§6.2: tag the generation's payloads with this queue id (stored on each payload row; NULL when unset)." },
                    "on_error": { "type": "string", "enum": ["continue", "fail_fast", "tripwire"], "description": "Error policy for this crawl. continue: a failed fetch publishes as an item and the queue continues (default). fail_fast: the first error stops the generation (the ring keeps the error so it drains). tripwire: pause in place once tripwire_errors errors accumulate." },
                    "max_depth": { "type": "integer", "minimum": 0, "description": "Model-decided depth cap: children deeper than this are not enqueued. Part of the crawl-local budget." },
                    "max_children": { "type": "integer", "minimum": 1, "description": "Maximum total children the crawl may enqueue (crawl-local budget)." },
                    "tripwire_errors": { "type": "integer", "minimum": 1, "description": "For on_error=tripwire: the error count that triggers an auto-pause (default 3)." },
                    "dedupe": { "type": "boolean", "description": "Arm the per-crawl seen-set (DOI + URL): a child matching either key is skipped. Reset with cancel_queue." }
                },
                "required": ["urls"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": "enqueue_tree",
            "description": "Spawn a generator-driven crawl (the runner-driven expansion path, spec §6.3/§6.5.4). Hand it a wave of children — {url, doi?, depth?} — and a background drain pulls each one, dedupes against the per-crawl seen-set (keyed on DOI and URL), respects the budget, and pushes survivors into the backlog; workers then claim them like any enqueue. Use for a declared/headless crawl you want the runner to drive; for an interactive crawl where YOU read digests and decide the next wave, enqueue_downloads with the crawl params is the primary path. The generator suspends in place on pause_queue and resumes exactly where it stopped. Returns {status: \"crawling\", items, dedupe: true} immediately — the drain enqueues asynchronously, so poll_completed to see what landed.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "items": { "type": "array", "items": { "type": "object", "properties": { "url": { "type": "string" }, "doi": { "type": "string" }, "depth": { "type": "integer", "minimum": 0 } }, "required": ["url"] }, "description": "The generator wave: the children to crawl. Pulled one at a time (pull-based state machine), so suspension state survives a pause." },
                    "max_depth": { "type": "integer", "minimum": 0, "description": "Depth cap: children deeper than this are not enqueued." },
                    "max_children": { "type": "integer", "minimum": 1, "description": "Maximum total children the crawl may enqueue." },
                    "on_error": { "type": "string", "enum": ["continue", "fail_fast", "tripwire"], "description": "Error policy for this crawl (default continue)." },
                    "tripwire_errors": { "type": "integer", "minimum": 1, "description": "For on_error=tripwire: the error count that triggers an auto-pause (default 3)." }
                },
                "required": ["items"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": "poll_completed",
            "description": "Single-reader drain of the ring buffer. Waits up to wait_ms for the first completed job, then drains up to max_items buffered entries in arrival (out-of-order) order. Each item: {job_id, url, status, http_status, bytes, elapsed_ms, digest}. digest is a truncated preview — the full text is offloaded to SQLite; fetch it with get_payload. Response also carries queue state: remaining_in_flight, buffered_in_ring, queued_in_backlog, completed_total, and heartbeats — the push-model observability channel (the taskrunner tasks$ analogue): one {seq, job_id, url, event (started|finished), status, elapsed_ms, text} per lifecycle event since the last poll. text is a ready-to-print `task#N started <url>` line (the felt-speed heartbeat), buffered separately from the result ring so it never consumes max_items slots. Call repeatedly between turns; if an item answers the question, call cancel_queue and answer immediately. A notifications/cancelled frame naming this request aborts the wait cooperatively (the report carries cancelled: true).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "max_items": { "type": "integer", "minimum": 1, "description": "Max entries to drain per call (default 10)." },
                    "wait_ms": { "type": "integer", "minimum": 0, "description": "How long to wait for the first item (default 500)." }
                },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "cancel_queue",
            "description": "Early-exit steering. Cancels the current generation: aborts in-flight fetches, drops the backlog, and flushes unread ring slots (offloaded payloads remain in SQLite). Returns {cancelled_in_flight, flushed_from_ring, backlog_dropped, completed_total}. A later enqueue_downloads respawns a fresh pool. Use when an early result already answers the question — that is the whole point of the pipeline.",
            "inputSchema": {
                "type": "object",
                "properties": { "reason": { "type": "string", "description": "Optional reason, recorded for the log." } },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "get_payload",
            "description": "Fetch the full offloaded text for a job_id (up to max_chars chars, default 24000). Use after poll_completed when the digest is not enough. Payloads live in SQLite (BP_DB), written by the producer pool at fetch time.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "job_id": { "type": "integer", "description": "job_id from a poll_completed item." },
                    "max_chars": { "type": "integer", "minimum": 1, "description": "Cap on returned characters (default 24000)." }
                },
                "required": ["job_id"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": "pause_queue",
            "description": "Suspend the generation in place (§6.7): workers stop claiming at their next job boundary (in-flight fetches finish and publish), a running crawl suspends its generator, and the backlog holds. Suspend, not cancel — resume_queue picks up exactly where things stopped. Use when a tripwire fires or you want to think without losing work.",
            "inputSchema": {
                "type": "object",
                "properties": { "reason": { "type": "string", "description": "Optional reason, recorded for the log." } },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "resume_queue",
            "description": "Resume a paused generation: wake the crawl drain and any workers parked on the pause notify. Pair with pause_queue.",
            "inputSchema": { "type": "object", "properties": {}, "additionalProperties": false }
        }),
        json!({
            "name": "poll_until",
            "description": "Condition-based wake (§6.7 monitoring). Like poll_completed, but waits until a condition holds (or wait_ms elapses) instead of just the first item: when=\"errors\" wakes once errors_at_least errors are observed, when=\"drained\" wakes once nothing is in flight and the ring is empty, when=\"any_item\" wakes on the first item. Returns the same PollReport shape (items + heartbeats + queue state). Use instead of polling in a loop while waiting for a tripwire or the crawl to finish. A notifications/cancelled frame naming this request aborts the wait cooperatively (the report carries cancelled: true).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "when": { "type": "string", "enum": ["any_item", "errors", "drained"], "description": "The wake condition (default any_item)." },
                    "errors_at_least": { "type": "integer", "minimum": 1, "description": "For when=\"errors\": the error count to wait for." },
                    "max_items": { "type": "integer", "minimum": 1, "description": "Max entries to drain (default 10)." },
                    "wait_ms": { "type": "integer", "minimum": 0, "description": "Overall deadline (default 5000)." }
                },
                "additionalProperties": false
            }
        }),
    ]
}