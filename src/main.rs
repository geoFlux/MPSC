//! mpsc-mcp — Decoupled MPSC backpressure pipeline for local LLM chat
//! agents, served as a stdio MCP server (JSON-RPC 2.0, newline-delimited).
//!
//! Transport contract (same shape Strata's harness expects — see
//! `custom-tools-mcp.mjs`):
//!   initialize / notifications\/initialized / ping / tools\/list / tools\/call
//! stdout carries protocol only; every diagnostic goes to stderr
//! (spec 01, Constraint 1).
//!
//! Tools:
//!   enqueue_downloads(urls, task_prompt?, workers?, on_error?, max_depth?,
//!                     max_children?, tripwire_errors?, dedupe?)
//!                                                      → queue + size pool + arm the crawl
//!   poll_completed(max_items?, wait_ms?)   → single-reader ring drain
//!   poll_until(when?, errors_at_least?, max_items?, wait_ms?) → condition-based wake
//!   cancel_queue(reason?)                  → early-exit steering
//!   pause_queue(reason?) / resume_queue    → suspend / resume in place
//!   get_payload(job_id, max_chars?)        → full offloaded text from SQLite

// Modules (fetch, pipeline, store) and the logln! macro live in lib.rs
// so integration tests can drive the pipeline in-process; main.rs is the
// stdio transport only.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use mpsc_mcp::fetch::{HttpConfig, HttpFetcher, Summarizer};
use mpsc_mcp::logln;
use mpsc_mcp::pipeline::{Pipeline, PipelineConfig, PollCondition};
use mpsc_mcp::tree::{CrawlBudget, ErrorPolicy};
use mpsc_mcp::store::Store;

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
            fetch_timeout: Duration::from_secs(env_u64("BP_FETCH_TIMEOUT_S", 15).max(1)),
            preview_chars: env_usize("BP_PREVIEW_CHARS", 1200),
            max_body_bytes: env_u64("BP_MAX_BODY_BYTES", mpsc_mcp::fetch::MAX_BODY_BYTES),
            user_agent: env_str(
                "BP_USER_AGENT",
                &format!("mpsc-mcp/{} (local research pipeline)", env!("CARGO_PKG_VERSION")),
            ),
            db_path,
            summarizer_url: std::env::var("BP_SUMMARIZER_URL")
                .ok()
                .filter(|v| !v.trim().is_empty()),
            summarizer_model: env_str("BP_SUMMARIZER_MODEL", "local-model"),
            summary_slots: env_usize("BP_SUMMARY_SLOTS", 2),
            summary_tokens: env_u64("BP_SUMMARY_TOKENS", 200) as u32,
            payload_chars: env_usize("BP_PAYLOAD_CHARS", 24_000),
        }
    }
}

// -------------------------------------------------------------------- main

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cfg = Config::from_env();

    let store = match Store::open(&cfg.db_path) {
        Ok(s) => Some(s),
        Err(e) => {
            logln!("WARNING: sqlite open failed ({}): {e} — payloads not offloaded", cfg.db_path.display());
            None
        }
    };
    if store.is_some() {
        logln!("payload store: {}", cfg.db_path.display());
    }

    let summarizer = cfg.summarizer_url.as_ref().map(|url| {
        logln!("summarizer: {url} model={} slots={} max_tokens={}", cfg.summarizer_model, cfg.summary_slots, cfg.summary_tokens);
        Arc::new(Summarizer::new(
            url,
            &cfg.summarizer_model,
            cfg.summary_tokens,
            cfg.summary_slots,
            &cfg.user_agent,
        ))
    });

    let fetcher = HttpFetcher::new(HttpConfig {
        timeout: cfg.fetch_timeout,
        user_agent: cfg.user_agent.clone(),
        max_body_bytes: cfg.max_body_bytes,
    });

    let pipe = Pipeline::new(
        PipelineConfig {
            workers: cfg.workers,
            ring_cap: cfg.ring_cap,
            preview_chars: cfg.preview_chars,
        },
        fetcher,
        store.clone(),
        summarizer,
    );

    logln!(
        "mpsc-mcp {} ready: workers={} ring_cap={} preview_chars={} fetch_timeout={:?} summarizer={}",
        env!("CARGO_PKG_VERSION"),
        cfg.workers,
        cfg.ring_cap,
        cfg.preview_chars,
        cfg.fetch_timeout,
        if cfg.summarizer_url.is_some() { "on" } else { "off (digest-only)" }
    );

    // --- stdio loop: one JSON-RPC message per line ---------------------
    let stdin = BufReader::new(tokio::io::stdin());
    let mut lines = stdin.lines();
    let mut stdout = tokio::io::stdout();

    loop {
        let line = match lines.next_line().await? {
            Some(l) => l,
            None => {
                logln!("stdin closed — shutting down");
                break;
            }
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let msg: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(e) => {
                logln!("bad JSON: {e}");
                let resp = json!({"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse error"}});
                write_frame(&mut stdout, &resp).await?;
                continue;
            }
        };
        if let Some(resp) = handle_request(&msg, &pipe, store.as_ref(), &cfg).await {
            write_frame(&mut stdout, &resp).await?;
        }
    }
    Ok(())
}

async fn write_frame<W: AsyncWriteExt + Unpin>(out: &mut W, resp: &Value) -> anyhow::Result<()> {
    // Newline-delimited framing: the frame itself must be ONE line.
    out.write_all(serde_json::to_string(resp)?.as_bytes()).await?;
    out.write_all(b"\n").await?;
    out.flush().await?;
    Ok(())
}

// ---------------------------------------------------------------- dispatch

async fn handle_request(
    msg: &Value,
    pipe: &Arc<Pipeline<HttpFetcher>>,
    store: Option<&Arc<Store>>,
    cfg: &Config,
) -> Option<Value> {
    let id = msg.get("id").cloned();
    let method = msg.get("method").and_then(|m| m.as_str()).unwrap_or("");

    // Notifications (no id) need no answer.
    if id.is_none() {
        if !method.starts_with("notifications/") && method != "initialized" {
            logln!("ignored message without id: {method}");
        }
        return None;
    }
    let id = id.unwrap();
    let params = msg.get("params").cloned().unwrap_or(Value::Null);

    let result = match method {
        "initialize" => json!({
            "protocolVersion": params.get("protocolVersion").and_then(|v| v.as_str()).unwrap_or("2024-11-05"),
            "capabilities": { "tools": { "listChanged": false } },
            "serverInfo": { "name": "mpsc-backpressure", "version": env!("CARGO_PKG_VERSION") },
        }),
        "ping" => json!({}),
        "tools/list" => json!({ "tools": tool_defs() }),
        "tools/call" => {
            let name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
            let args = params.get("arguments").cloned().unwrap_or(json!({}));
            logln!("tools/call {name}");
            call_tool(name, &args, pipe, store, cfg).await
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

fn tool_text(value: Value) -> Value {
    json!({ "content": [ { "type": "text", "text": serde_json::to_string_pretty(&value).unwrap_or_else(|_| value.to_string()) } ] })
}

fn tool_error(text: &str) -> Value {
    json!({ "content": [ { "type": "text", "text": text } ], "isError": true })
}

async fn call_tool(
    name: &str,
    args: &Value,
    pipe: &Arc<Pipeline<HttpFetcher>>,
    store: Option<&Arc<Store>>,
    cfg: &Config,
) -> Value {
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
                pipe.configure_crawl(
                    CrawlBudget { max_depth, max_children },
                    policy,
                    tripwire.unwrap_or(0),
                    dedupe,
                )
                .await;
            }
            let rep = pipe.enqueue_workers(urls, task_prompt, workers).await;
            tool_text(json!(rep))
        }
        "poll_completed" => {
            let max_items = args.get("max_items").and_then(|v| v.as_u64()).unwrap_or(10).max(1) as usize;
            let wait_ms = args.get("wait_ms").and_then(|v| v.as_u64()).unwrap_or(500);
            let rep = pipe.poll(max_items, wait_ms).await;
            tool_text(json!(rep))
        }
        "cancel_queue" => {
            let reason = args.get("reason").and_then(|v| v.as_str()).map(String::from);
            let rep = pipe.cancel(reason).await;
            tool_text(json!(rep))
        }
        "get_payload" => {
            let job_id = match args.get("job_id").and_then(|v| v.as_i64()) {
                Some(j) => j,
                None => return tool_error("job_id: expected an integer"),
            };
            let max_chars = args.get("max_chars").and_then(|v| v.as_u64()).unwrap_or(cfg.payload_chars as u64) as usize;
            let Some(store) = store else {
                return tool_error("no payload store configured (BP_DB open failed at startup)");
            };
            match store.get(job_id).await {
                Ok(Some(p)) => {
                    let total_chars = p.text.chars().count();
                    let text: String = p.text.chars().take(max_chars).collect();
                    tool_text(json!({
                        "job_id": p.job_id,
                        "url": p.url,
                        "status": p.status,
                        "http_status": p.http_status,
                        "bytes": p.bytes,
                        "fetched_at_ms": p.fetched_at_ms,
                        "elapsed_ms": p.elapsed_ms,
                        "task_prompt": p.task_prompt,
                        "total_chars": total_chars,
                        "truncated": total_chars > text.chars().count(),
                        "text": text,
                    }))
                }
                Ok(None) => tool_error(&format!("no payload stored for job_id {job_id}")),
                Err(e) => tool_error(&format!("store read failed: {e}")),
            }
        }
        "pause_queue" => {
            pipe.pause();
            let reason = args.get("reason").and_then(|v| v.as_str()).map(String::from);
            logln!(
                "queue paused{}",
                reason.as_deref().map(|r| format!(": {r}")).unwrap_or_default()
            );
            tool_text(json!({ "paused": true, "reason": reason }))
        }
        "resume_queue" => {
            pipe.resume();
            logln!("queue resumed");
            tool_text(json!({ "paused": false }))
        }
        "poll_until" => {
            let when = args.get("when").and_then(|v| v.as_str()).unwrap_or("any_item");
            let cond = match when {
                "drained" => PollCondition::Drained,
                "errors" => {
                    let n = args
                        .get("errors_at_least")
                        .and_then(|v| v.as_u64())
                        .unwrap_or(1) as usize;
                    PollCondition::ErrorsAtLeast(n)
                }
                _ => PollCondition::AnyItem,
            };
            let max_items = args.get("max_items").and_then(|v| v.as_u64()).unwrap_or(10).max(1) as usize;
            let wait_ms = args.get("wait_ms").and_then(|v| v.as_u64()).unwrap_or(5000);
            let rep = pipe.poll_until(cond, max_items, wait_ms).await;
            tool_text(json!(rep))
        }
        other => tool_error(&format!("unknown tool: {other}")),
    }
}

// -------------------------------------------------------------- tool defs

fn tool_defs() -> Value {
    json!([
        {
            "name": "enqueue_downloads",
            "description": "Queue URLs for background fetch. Returns immediately ({queued, status: \"running\"}) — a bounded pool of worker tasks fetches them in parallel and publishes compact results to a bounded ring buffer that poll_completed drains. Results arrive OUT OF ORDER: a worker that finishes job #3 immediately claims job #11, so fast jobs never wait on slow ones. Optional task_prompt steers per-job summarization when a summarizer is configured. When the ring fills, producers park until the reader drains (backpressure). Call again to add to a running queue. Optional §6 crawl params arm the dynamic task tree: on_error / max_depth / max_children / tripwire_errors set the error policy and budget; dedupe turns on the per-crawl seen-set (DOI + URL) so re-enqueued citations don't re-fetch.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "urls": { "type": "array", "items": { "type": "string" }, "description": "URLs to fetch (any count; the pool bounds concurrency, not the queue)." },
                    "task_prompt": { "type": "string", "description": "Optional steering text for worker-level summarization (what the orchestrator cares about)." },
                    "workers": { "type": "integer", "minimum": 1, "description": "Pool size for the generation this enqueue spawns (default: BP_WORKERS env). More → extra worker tasks spawn immediately; fewer → surplus workers retire after their current job. EnqueueReport.workers reports the effective pool size." },
                    "on_error": { "type": "string", "enum": ["continue", "fail_fast", "tripwire"], "description": "Error policy for this crawl. continue: a failed fetch publishes as an item and the queue continues (default). fail_fast: the first error stops the generation (the ring keeps the error so it drains). tripwire: pause in place once tripwire_errors errors accumulate." },
                    "max_depth": { "type": "integer", "minimum": 0, "description": "Model-decided depth cap: children deeper than this are not enqueued. Part of the crawl-local budget." },
                    "max_children": { "type": "integer", "minimum": 1, "description": "Maximum total children the crawl may enqueue (crawl-local budget)." },
                    "tripwire_errors": { "type": "integer", "minimum": 1, "description": "For on_error=tripwire: the error count that triggers an auto-pause (default 3)." },
                    "dedupe": { "type": "boolean", "description": "Arm the per-crawl seen-set (DOI + URL): a child matching either key is skipped. Reset with cancel_queue." }
                },
                "required": ["urls"],
                "additionalProperties": false
            }
        },
        {
            "name": "poll_completed",
            "description": "Single-reader drain of the ring buffer. Waits up to wait_ms for the first completed job, then drains up to max_items buffered entries in arrival (out-of-order) order. Each item: {job_id, url, status, http_status, bytes, elapsed_ms, digest}. digest is a truncated preview — the full text is offloaded to SQLite; fetch it with get_payload. Response also carries queue state: remaining_in_flight, buffered_in_ring, queued_in_backlog, completed_total. Call repeatedly between turns; if an item answers the question, call cancel_queue and answer immediately.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "max_items": { "type": "integer", "minimum": 1, "description": "Max entries to drain per call (default 10)." },
                    "wait_ms": { "type": "integer", "minimum": 0, "description": "How long to wait for the first item (default 500)." }
                },
                "additionalProperties": false
            }
        },
        {
            "name": "cancel_queue",
            "description": "Early-exit steering. Cancels the current generation: aborts in-flight fetches, drops the backlog, and flushes unread ring slots (offloaded payloads remain in SQLite). Returns {cancelled_in_flight, flushed_from_ring, backlog_dropped, completed_total}. A later enqueue_downloads respawns a fresh pool. Use when an early result already answers the question — that is the whole point of the pipeline.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "reason": { "type": "string", "description": "Optional reason, recorded for the log." }
                },
                "additionalProperties": false
            }
        },
        {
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
        },
        {
            "name": "pause_queue",
            "description": "Suspend the generation in place (§6.7): workers stop claiming at their next job boundary (in-flight fetches finish and publish), a running crawl suspends its generator, and the backlog holds. Suspend, not cancel — resume_queue picks up exactly where things stopped. Use when a tripwire fires or you want to think without losing work.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "reason": { "type": "string", "description": "Optional reason, recorded for the log." }
                },
                "additionalProperties": false
            }
        },
        {
            "name": "resume_queue",
            "description": "Resume a paused generation: wake the crawl drain and any workers parked on the pause notify. Pair with pause_queue.",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": false
            }
        },
        {
            "name": "poll_until",
            "description": "Condition-based wake (§6.7 monitoring). Like poll_completed, but waits until a condition holds (or wait_ms elapses) instead of just the first item: when=\"errors\" wakes once errors_at_least errors are observed, when=\"drained\" wakes once nothing is in flight and the ring is empty, when=\"any_item\" wakes on the first item. Returns the same PollReport shape. Use instead of polling in a loop while waiting for a tripwire or the crawl to finish.",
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
        }
    ])
}