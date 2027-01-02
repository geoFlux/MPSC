# mpsc-mcp

Decoupled **MPSC backpressure pipeline** for local LLM chat agents, served as
a stdio MCP server (JSON-RPC 2.0, newline-delimited). Reference implementation
of the [MPSC backpressure architecture spec](01_MPSC_Backpressure_Architecture_Spec.md)
([Rust implementation guide](02_Rust_MCP_Implementation_Guide.md)), speaking the
**2026-07-28 dual-era wire** with the MCP **tasks** extension: a client that
never sends `_meta` gets the legacy contract, a modern client gets version
negotiation, `server/discover`, and task handles per generation. The wire
contract is [`docs/PROTOCOL.md`](docs/PROTOCOL.md); the driving protocol is
[`AGENTS.md`](AGENTS.md).

An LLM cannot fetch while it waits: a tool call halts token generation at the
stop token, the host fetches, prefill re-runs. Native parallel tool calling
adds a synchronous barrier â€” every `tool_call_id` must resolve before the next
forward pass, one slow server stalls all N. This server moves queue management
out of the turn loop entirely:

```text
[backlog VecDeque] â”€â”€popâ”€â”€> K worker tasks (bounded pool, default 16)
                                â”‚  fetch â†’ digest â†’ SQLite offload
                                â–¼
                   MPSC bounded ring (tokio mpsc, cap 32)
                   send().await parks producers when full  â† backpressure
                                â”‚
                                â–¼  single reader
                   poll_completed(max_items, wait_ms) drain
```

Fast jobs never wait on slow ones; results surface **out of order**; the
orchestrator polls in micro-batches between turns and can **cancel mid-flight**
the moment an early result answers the question.

## Tools

Eight tools â€” the four core plus the Â§6 dynamic-task-tree surface:

| Tool | Contract |
|---|---|
| `enqueue_downloads(urls, task_prompt?, workers?, on_error?, max_depth?, max_children?, tripwire_errors?, dedupe?)` | Queue + (re)spawn pool; returns `{queued, status:"running"}` immediately. The crawl params arm the Â§6 tree: error policy, budget, and the per-crawl seen-set. |
| `enqueue_tree(items[], on_error?, max_depth?, max_children?, tripwire_errors?)` | Runner-driven crawl: hand it a wave of `{url, doi?, depth?}` children; a background drain pulls each, dedupes (DOI + URL), respects the budget, enqueues survivors. Returns `{status:"crawling", items}`. |
| `poll_completed(max_items?=10, wait_ms?=500)` | Waits up to `wait_ms` for the first item, drains up to `max_items` in arrival order; returns items + queue state + heartbeats. |
| `poll_until(when?, errors_at_least?, max_items?, wait_ms?)` | Condition-based wake (`any_item` / `errors` / `drained`) instead of polling in a loop while you wait. |
| `cancel_queue(reason?)` | Early exit: cancel generation, drop backlog, flush ring; next enqueue respawns. |
| `pause_queue(reason?)` / `resume_queue()` | Suspend / resume the generation **in place** â€” workers park at job boundaries, the crawl drain suspends, the backlog holds. |
| `get_payload(job_id, max_chars?)` | Full offloaded text from SQLite (digests in poll are truncated). |

Full payloads live in SQLite (`payloads.db`, WAL); the ring carries 100â€“200
token digests only, so poll responses never bloat the context window.

Tasks-capable clients also get `tasks/get` / `tasks/list` / `tasks/result` /
`tasks/cancel` (plus a proposal-only `tasks/update`): one task per generation,
a 250 ms monitor bridging heartbeats into `statusMessage`, and a terminal
result carrying the counters. Completion is work-done, not ring-empty.

## Build & run

```powershell
cargo build --release          # target\release\mpsc-mcp.exe
python tools\fixture_server.py 18099   # optional fixture for tests/bench
cargo test                     # 95 tests (in-process + a stdio end-to-end smoke)
cargo run --example bench      # baseline benchmark (see docs/BENCH.md)
```

Baseline (2026-12-27, debug, loopback, K=10): 40 mixed-delay URLs â€” 50.9 s
serial work in **6.16 s (8.3Ã—)**; early-exit demo â€” target at index 27 of 40
answered at **3.00 s vs 38.4 s serial (12.8Ã—)**.

## Configuration (env)

| Var | Default | Meaning |
|---|---|---|
| `BP_WORKERS` | 16 | Producer pool size (K); per-enqueue `workers` overrides it |
| `BP_RING_CAP` | 32 | Ring capacity (M) â€” backpressure threshold |
| `BP_FETCH_TIMEOUT_S` | 15 | Per-fetch timeout |
| `BP_PREVIEW_CHARS` | 1200 | Ring-buffer digest size |
| `BP_MAX_BODY_BYTES` | 8 MiB | Per-response body cap |
| `BP_USER_AGENT` | `mpsc-backpressure-mcp/0.3` | Outbound UA |
| `BP_DB` | `<exe dir>\payloads.db` | SQLite offload path |
| `BP_SUMMARIZER_URL` | â€” | OpenAI-compatible endpoint (llama.cpp server) for worker-level summarization |
| `BP_SUMMARIZER_MODEL` | `local-model` | Model name sent to the summarizer |
| `BP_SUMMARY_SLOTS` | 2 | Concurrent summarization slots (VRAM guard) |
| `BP_SUMMARY_TOKENS` | 200 | Max summarizer tokens |
| `BP_PAYLOAD_CHARS` | 24000 | `get_payload` truncation cap |

Diagnostics go to **stderr** only â€” stdout is JSON-RPC framing (spec
Constraint 1).

## Wiring into Strata

Strata launches stdio MCP servers as child processes. Settings â†’ Tools â†’ add
a **server** tool whose address is the binary; `tools-settings.mjs` writes it
into the profile as:

```json
"servers": {
  "custom-<id>": { "command": "C:\\...\\mpsc-mcp\\target\\release\\mpsc-mcp.exe",
                   "args": [], "timeoutSec": 300 }
}
```

Tools then appear to the chat model as `mcp__custom-<id>__*`. (Equivalent
plugin form: `@deepseek-ai/dsh-mcp-client`, `transport: "stdio"`.)

## Layout

```text
src/lib.rs         module decls + the logln! macro (lib/bin split so tests link in-process)
src/main.rs        stdio JSON-RPC loop, env config, tool + tasks dispatch, stderr logging
src/pipeline.rs    Pipeline: backlog, pool, ring, cancel generations, Â§6 crawl drain + unit tests
src/tasks.rs       MCP tasks: TaskRecord, status mapping, monitor task, result builder
src/fetch.rs       HttpFetcher (reqwest/rustls), HTMLâ†’text, digest, Summarizer
src/store.rs       SQLite offload (rusqlite, WAL): payloads + tasks table
src/tree.rs        Â§6 task tree: Generator, SeenSet (DOI+URL dedupe), CrawlBudget, ErrorPolicy
tests/             95 tests: stdio_smoke, task_tree, tasks, spec_conformance, anomaly, boundaries, http_fetch
examples/bench.rs      baseline benchmark driver
tools/             fixture_server.py, worker_sweep.py, mutation_test.py, crawl_tree.py
docs/              PROTOCOL.md (wire contract), TESTS.md, BENCH.md
.github/           CI (cargo test), issue templates, CONTRIBUTING.md
```

## Known deviations from spec 01

- `Fetcher` returns a boxed future (AFIT futures carry no `Send` guarantee
  across `tokio::spawn`).
- `get_payload` is beyond the spec's three named tools (offloaded text needs a
  retrieval path or Constraint 2's offload is a write-only archive); the Â§6
  tree surface (`enqueue_tree`, `poll_until`, `pause_queue`, `resume_queue`)
  extends the set to eight.
- `cancel_queue` also drops the backlog and swaps in a fresh cancellation
  generation (spec: cancel + flush ring); a later enqueue respawns the pool.
- `RunningGuard` (RAII) keeps the `running` counter honest when a fetch
  panics mid-flight â€” a leaked count would strand polls at `running > 0`.
- `tasks/update` (resume/cancel steering) is a proposal-only superset â€” not
  in the SDK's 2026 registry; documented in `docs/PROTOCOL.md`, not assumed
  by clients. Task handles emit both families (`resultType: "task"` + nested
  `task` object alongside intact `content[]`) so 2025 clients are unharmed.
