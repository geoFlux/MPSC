# mpsc-mcp

Decoupled **MPSC backpressure pipeline** for local LLM chat agents, served as
a stdio MCP server (JSON-RPC 2.0, newline-delimited). Reference
implementation of `AutoVetticAi/MPSC Back pressure LLM Pipeline/01_MPSC_Backpressure_Architecture_Spec.md`
(v3 — Rust); companion guide: `02_Rust_MCP_Implementation_Guide.md` next to
the spec.

An LLM cannot fetch while it waits: a tool call halts token generation at the
stop token, the host fetches, prefill re-runs. Native parallel tool calling
adds a synchronous barrier — every `tool_call_id` must resolve before the next
forward pass, one slow server stalls all N. This server moves queue management
out of the turn loop entirely:

```text
[backlog VecDeque] ──pop──> K worker tasks (bounded pool, e.g. 10)
                                │  fetch → digest → SQLite offload
                                ▼
                   MPSC bounded ring (tokio mpsc, cap 32)
                   send().await parks producers when full  ← backpressure
                                │
                                ▼  single reader
                   poll_completed(max_items, wait_ms) drain
```

Fast jobs never wait on slow ones; results surface **out of order**; the
orchestrator polls in micro-batches between turns and can **cancel mid-flight**
the moment an early result answers the question.

## Tools

| Tool | Contract |
|---|---|
| `enqueue_downloads(urls, task_prompt?)` | Queue + (re)spawn pool; returns `{queued, status:"running"}` immediately. |
| `poll_completed(max_items?=10, wait_ms?=500)` | Waits up to `wait_ms` for the first item, drains up to `max_items` in arrival order; returns items + queue state. |
| `cancel_queue(reason?)` | Early exit: cancel generation, drop backlog, flush ring; next enqueue respawns. |
| `get_payload(job_id, max_chars?)` | Full offloaded text from SQLite (digests in poll are truncated). |

Full payloads live in SQLite (`payloads.db`, WAL); the ring carries 100–200
token digests only, so poll responses never bloat the context window.

## Build & run

```powershell
cargo build --release          # target\release\mpsc-mcp.exe
python tools\fixture_server.py 18099   # optional fixture for tests/bench
cargo test                     # 7 unit + 1 stdio end-to-end
cargo run --example bench      # baseline benchmark (see BENCH.md)
```

Baseline (2026-12-27, debug, loopback, K=10): 40 mixed-delay URLs — 50.9 s
serial work in **6.16 s (8.3×)**; early-exit demo — target at index 27 of 40
answered at **3.00 s vs 38.4 s serial (12.8×)**.

## Configuration (env)

| Var | Default | Meaning |
|---|---|---|
| `BP_WORKERS` | 16 | Producer pool size (K); per-enqueue `workers` overrides it |
| `BP_RING_CAP` | 32 | Ring capacity (M) — backpressure threshold |
| `BP_FETCH_TIMEOUT_S` | 15 | Per-fetch timeout |
| `BP_PREVIEW_CHARS` | 1200 | Ring-buffer digest size |
| `BP_MAX_BODY_BYTES` | 8 MiB | Per-response body cap |
| `BP_USER_AGENT` | `mpsc-mcp/0.1 (…)`) | Outbound UA |
| `BP_DB` | `<exe dir>\payloads.db` | SQLite offload path |
| `BP_SUMMARIZER_URL` | — | OpenAI-compatible endpoint (llama.cpp server) for worker-level summarization |
| `BP_SUMMARIZER_MODEL` | `local-model` | Model name sent to the summarizer |
| `BP_SUMMARY_SLOTS` | 2 | Concurrent summarization slots (VRAM guard) |
| `BP_SUMMARY_TOKENS` | 200 | Max summarizer tokens |
| `BP_PAYLOAD_CHARS` | 24000 | `get_payload` truncation cap |

Diagnostics go to **stderr** only — stdout is JSON-RPC framing (spec
Constraint 1).

## Wiring into Strata

Strata launches stdio MCP servers as child processes. Settings → Tools → add
a **server** tool whose address is the binary; `tools-settings.mjs` writes it
into the profile as:

```json
"servers": {
  "custom-<id>": { "command": "C:\\...\\mpsc-mcp\\target\\release\\mpsc-mcp.exe",
                   "args": [], "timeoutSec": 300 }
}
```

Tools then appear to the chat model as `mcp__custom-<id>__*`. (Equivalent
plugin form: `@deepseek-ai/dsh-mcp-client`, `transport: "stdio"` — the same
shape the built-in strata-memory/visual-browser servers use.)

## Layout

```text
src/main.rs        stdio JSON-RPC loop, env config, tool dispatch, stderr logging
src/pipeline.rs    RingBufferPipeline: backlog, pool, ring, cancel generations + unit tests
src/fetch.rs       HttpFetcher (reqwest/rustls), HTML→text, digest, Summarizer
src/store.rs       SQLite offload (rusqlite, WAL)
tests/stdio_smoke.rs   end-to-end: spawned binary over stdio vs fixture HTTP server
examples/bench.rs      baseline benchmark driver
tools/fixture_server.py  fixture HTTP server (delays, /target, /big, /404)
```

## Known deviations from spec 01

- `Fetcher` returns a boxed future (AFIT futures carry no `Send` guarantee
  across `tokio::spawn`).
- `get_payload` is a fourth tool (spec names three; offloaded text needs a
  retrieval path or Constraint 2's offload is a write-only archive).
- `cancel_queue` also drops the backlog and swaps in a fresh cancellation
  generation (spec: cancel + flush ring); a later enqueue respawns the pool.
- `RunningGuard` (RAII) keeps the `running` counter honest when a fetch
  panics mid-flight — a leaked count would strand polls at `running > 0`.