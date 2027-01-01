# Rust MCP Implementation Guide

> **Companion to `01_MPSC_Backpressure_Architecture_Spec.md` (v3 — Rust)**  
> **Reference implementation:** `Workspace\mpsc-mcp` (crate `mpsc-mcp`, built 2026-12-27)  
> **Transport:** JSON-RPC 2.0 over `stdio`, newline-delimited  
> **Toolchain:** rustc/cargo 1.100.1 (GNU), edition 2024

---

## 1. Cargo.toml

```toml
[package]
name = "mpsc-mcp"
version = "0.1.0"
edition = "2024"

[dependencies]
anyhow = "1"
regex = "1"
reqwest = { version = "0.12", default-features = false, features = ["rustls-tls", "json", "charset", "http2"] }
rusqlite = { version = "0.32", features = ["bundled"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
tokio = { version = "1", features = ["rt-multi-thread", "macros", "time", "sync", "io-std", "io-util"] }
tokio-util = { version = "0.7", features = ["full"] }   # CancellationToken

[dev-dependencies]
tokio = { version = "1", features = ["full", "process", "io-util"] }

[profile.release]
lto = true
```

`rustls-tls` (not native-tls) keeps the build self-contained on the GNU
toolchain; `rusqlite/bundled` compiles SQLite from source — no DLL hunting.
`tokio-util` needs `full`; its `CancellationToken` is not behind a narrow
feature in 0.7.x.

## 2. Pipeline core (`src/pipeline.rs`)

Topology: `VecDeque` backlog → K worker tasks → bounded `mpsc` ring → one
reader. The worker loop, condensed:

```rust
async fn worker_loop(self: Arc<Self>) {
    let token = self.cancel.lock().await.clone();      // generation token
    loop {
        // --- claim next job (Notify + enable: no lost wakeups) ---
        let job = loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();                // register BEFORE locking
            let popped = {
                let mut b = self.backlog.lock().await;
                if token.is_cancelled() { None } else { b.pop_front() }
            };
            match popped {
                Some(j) => break j,
                None => {
                    if token.is_cancelled() { return; }
                    notified.await;
                }
            }
        };

        self.counters.queued.fetch_sub(1, Ordering::SeqCst);
        self.counters.running.fetch_add(1, Ordering::SeqCst);
        let _run_guard = RunningGuard { counters: Arc::clone(&self.counters) }; // RAII:
        let _permit = self.semaphore.acquire().await;                            // panic-safe

        let started = Instant::now();
        let outcome = tokio::select! {
            o = self.fetcher.fetch(&job) => o,
            _ = token.cancelled() => continue,        // abandoned mid-flight
        };

        // digest + SQLite offload (full text leaves the ring here) ...

        // --- publish to the ring (backpressure point) ---
        let sent = tokio::select! {
            r = self.ring_tx.send(result) => r.is_ok(),   // parks when ring full
            _ = token.cancelled() => false,
        };
        if sent {
            self.counters.completed.fetch_add(1, Ordering::SeqCst);
            self.counters.buffered.fetch_add(1, Ordering::SeqCst);
        }
    }
}
```

Four implementation details the spec leaves open, decided here:

1. **Notify + `enable()` before the backlog lock.** A worker enables its
   `Notified` future *before* locking, so any `notify_waiters` landing after
   that point is guaranteed to wake it; an enqueue that pushed before the
   worker's check is found on re-check. No lost-wakeup window in either
   direction.
2. **`RunningGuard` (RAII).** A fetch that panics mid-flight would otherwise
   leak the `running` count and strand every later poll at `running > 0`.
   The guard decrements on drop — including panic unwind. (Found by test:
   a regex backreference panic in the HTML stripper leaked four counts.)
3. **Counters mean what they say.** `buffered` increments only *after*
   `send().await` succeeds — a producer parked on a full ring is `running`,
   not `buffered`. `completed` counts published results, not finished
   fetches.
4. **Cancel generations.** `cancel_queue` snapshots `queued + running`,
   cancels the current `CancellationToken`, drops the backlog, flushes unread
   ring slots, sets `workers_spawned = 0`, and swaps in a fresh token. The
   next `enqueue_downloads` respawns the pool. In-flight workers observe the
   cancelled token through their `select!` arms and exit.

`enqueue` takes `self: &Arc<Self>` because spawning workers hands each task
its own owned `Arc` (arbitrary self types).

## 3. JSON-RPC stdio loop (`src/main.rs`)

One message per line on stdin; one response per line on stdout; **all logs
to stderr** (spec Constraint 1). The dispatch surface matches what Strata's
harness expects (verified against `custom-tools-mcp.mjs`, the app's own
stdio MCP server):

```rust
match method {
    "initialize" => json!({
        "protocolVersion": params.get("protocolVersion")...unwrap_or("2024-11-05"),
        "capabilities": { "tools": { "listChanged": false } },
        "serverInfo": { "name": "mpsc-backpressure", "version": env!("CARGO_PKG_VERSION") },
    }),
    "ping" => json!({}),
    "tools/list" => json!({ "tools": tool_defs() }),
    "tools/call" => call_tool(name, args, ...).await,   // content:[{type:"text",text}]
    other => error -32601,
}
// messages without an id are notifications — no answer.
```

Frames must be **one line**: `serde_json::to_string` (compact) on the way
out; pretty-printing lives inside the tool's text content, where newlines
are JSON-escaped. Tool errors (bad args, unknown job) return
`{content, isError:true}` per MCP convention; protocol errors return
JSON-RPC `error`.

Four tools are exposed: the spec's three (`enqueue_downloads`,
`poll_completed`, `cancel_queue`) plus `get_payload(job_id)` — offloaded
text needs a retrieval path, or Constraint 2's offload is a write-only
archive.

## 4. Fetch, digest, offload (`src/fetch.rs`, `src/store.rs`)

- **Fetcher trait returns a boxed future** (`Pin<Box<dyn Future + Send>>`),
  not `async fn` in trait: an AFIT's opaque future carries no `Send`
  guarantee across the `tokio::spawn` boundary.
- **Body cap** (`BP_MAX_BODY_BYTES`, default 8 MiB) enforced via `chunk()`
  streaming — a runaway page cannot OOM the producer pool.
- **HTML → text** is a dumb stripper (script/style/noscript blocks,
  comments, tags → spaces, entity decode, title capture). The `regex` crate
  has **no backreferences** — `</\1>` panics at parse time; use
  `</(?:script|style|noscript)>`. (Also found by test.)
- **Digest**: title line + first `BP_PREVIEW_CHARS` (default 1200 ≈ 300
  tokens) at a word boundary. Spec asks 100–200 tokens; 1200 chars is the
  adjustable knob.
- **Offload**: `payloads(job_id, url, status, http_status, bytes,
  fetched_at_ms, elapsed_ms, task_prompt, text)` in WAL-mode SQLite;
  `INSERT OR REPLACE` per job.
- **Summarizer** (optional, `BP_SUMMARIZER_URL`): OpenAI-compatible
  `/v1/chat/completions` POST per job, bounded by `BP_SUMMARY_SLOTS`
  (default 2) so summarization doesn't stampede VRAM shared with the
  interactive model. Failure falls back to the plain digest.

## 5. Configuration

| Var | Default | Meaning |
|---|---|---|
| `BP_WORKERS` | 10 | Producer pool size (K) |
| `BP_RING_CAP` | 32 | Ring capacity (M) |
| `BP_FETCH_TIMEOUT_S` | 15 | Per-fetch timeout |
| `BP_PREVIEW_CHARS` | 1200 | Digest size |
| `BP_MAX_BODY_BYTES` | 8388608 | Body cap |
| `BP_DB` | `<exe dir>\payloads.db` | SQLite path |
| `BP_SUMMARIZER_URL` / `_MODEL` / `_SLOTS` / `_TOKENS` | off / `local-model` / 2 / 200 | Summarizer |
| `BP_PAYLOAD_CHARS` | 24000 | `get_payload` cap |

## 6. Wiring into Strata Desktop

Strata launches stdio MCP servers as child processes. Two equivalent routes:

**Settings → Tools → server** (address = binary path). `tools-settings.mjs`
writes it into the profile builder as:

```json
"servers": {
  "custom-<id>": { "command": "C:\\...\\mpsc-mcp\\target\\release\\mpsc-mcp.exe",
                   "args": [], "timeoutSec": 300 }
}
```

Tools appear to the chat model as `mcp__custom-<id>__*`.

**Plugin form** (same shape as the built-in servers):

```json
{ "id": "mcp-mpsc", "name": "@deepseek-ai/dsh-mcp-client",
  "config": { "serverName": "mpsc-backpressure", "transport": "stdio",
              "command": "C:\\...\\mpsc-mcp.exe", "args": [], "env": {} } }
```

Driving protocol for the chat model: see `Workspace\mpsc-mcp\AGENTS.md`
(enqueue → poll micro-batches → digests → cancel on answer).

## 7. Tests & baseline results

- **7 unit tests** (`pipeline.rs`, `fetch.rs`): out-of-order arrival, ring
  backpressure parking producers, cancel + generation respawn, idle poll
  timeout, error status through the ring, HTML stripping regression, digest
  truncation.
- **1 end-to-end test** (`tests/stdio_smoke.rs`): spawns the real binary,
  drives it over stdio against an in-process fixture HTTP server — handshake,
  tools/list, out-of-order arrival over real sockets, digest + SQLite
  offload + `get_payload`, http/error statuses, cancel semantics, respawn,
  clean EOF shutdown.
- **Baseline bench** (`examples/bench.rs`, `BENCH.md`, 2026-12-27, debug,
  loopback, K=10): 40 mixed-delay URLs — 50.9 s of serial fetch work drained
  in **6.16 s (8.3×)**; first result 218 ms. Early exit: target at index 27
  of 40 answered at **3.00 s vs 38.4 s serial (12.8×)**; cancel dropped 21
  in-flight + 11 backlog with zero ring flush.

## 8. Deviations from spec 01 (summary)

| # | Spec | Implementation | Why |
|---|---|---|---|
| 1 | `async fn fetch` | boxed `Pin<Box<dyn Future + Send>>` | AFIT futures aren't `Send` across `tokio::spawn` |
| 2 | three tools | four (`get_payload` added) | offloaded text needs a retrieval path |
| 3 | cancel = token + flush ring | + drop backlog + generation swap | early exit means the remaining jobs are pointless; respawn needs a clean slate |
| 4 | (unspecified) | `RunningGuard` RAII | panic in a fetch must not leak the `running` count |
| 5 | (unspecified) | Notify + `enable()`-before-lock | lost-wakeup-free worker parking |