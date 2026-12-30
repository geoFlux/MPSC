# Contributing to mpsc-mcp

## Layout

```text
src/lib.rs        module decls + the logln! macro (lib/bin split so tests link in-process)
src/main.rs       stdio JSON-RPC loop, env config, tool + tasks dispatch, stderr logging
src/pipeline.rs   Pipeline: backlog, pool, ring, cancel generations, §6 crawl drain
src/tasks.rs      MCP tasks: TaskRecord, status mapping, monitor task, result builder
src/fetch.rs      HttpFetcher (reqwest/rustls), HTML→text, digest, Summarizer
src/store.rs      SQLite offload (rusqlite, WAL): payloads + tasks table
src/tree.rs       §6 task tree: Generator, SeenSet (DOI+URL dedupe), CrawlBudget, ErrorPolicy
tests/            the suite — docs/TESTS.md maps every lesson to its test
tools/            fixture_server.py, worker_sweep.py, mutation_test.py, crawl_tree.py
docs/             PROTOCOL.md (wire contract), TESTS.md, BENCH.md
```

The lib/bin split is load-bearing: unit tests link the pipeline in-process;
`tests/stdio_smoke.rs` and the MCP-level tests spawn the **real** binary.

## Build and test

```powershell
cargo build                  # debug
cargo test --no-fail-fast    # 95 tests, no external fixtures
```

The harness lives in the repo (`tests/common/mod.rs`): MockHttp (raw
TcpListener HTTP mock with fault injection), FaultyFetcher (pipeline-level
fetcher with per-URL delays and fail-at-N), McpDriver (spawns the real
binary over stdio with a temp DB). No Python, no network, no fixtures —
CI is `cargo test` and nothing else.

## House style

- **Conventional commits** — `feat:` / `fix:` / `docs:` / `chore:` /
  `perf:`, imperative subject ≤72, a why-paragraph body.
- **Tests are the spec.** A bug is not fixed until a test exhibits it.
  Contract changes land with their conformance test in the same commit.
- **Determinism first.** Assert state (counters, report fields, order);
  wall clocks only as deadlock guards, never as measurements. Delays in
  FaultyFetcher exist to *order events*, not to measure speed. The full
  rules and the conservation invariant are in `docs/TESTS.md`.
- **stdout is JSON-RPC framing; all logs go to stderr.** The binary is a
  stdio child process — any stray `println!` corrupts the wire. The
  stdout-hygiene test reads captured stderr and pins this.
- **GFM-clean markdown** — single-line code spans, blank line before `---`.

## Where to look when something misbehaves

- Wire contract (versions, `resultType`, `-32022`, logLevel gate, tasks
  lifecycle): `docs/PROTOCOL.md`.
- Driving protocol for the chat model / orchestrator: `AGENTS.md`.
- Fault taxonomy and the two real bugs the suite found: `docs/TESTS.md`.
- Pool-size choices: the sweep table at the end of `docs/TESTS.md`.