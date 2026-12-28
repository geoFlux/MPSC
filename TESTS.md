# TESTS.md — the mpsc-mcp suite, and what SQLite's testing doc bought us

Run: `cargo test` (debug). 45 tests: 7 lib unit + 11 anomaly + 11 boundaries
+ 5 http_fetch + 10 spec_conformance + 1 stdio_smoke.

Harness lives in the repo (`tests/common/mod.rs`), all in-process Rust:

- **MockHttp** — raw `TcpListener` HTTP mock with routes (`/ok`, `/plain`,
  `/noctype`, `/ctjson`, `/404`, `/500`, `/empty`, `/big/{n}`, `/slow/{ms}`,
  `/boom` close-mid-body, `/half` lying Content-Length) plus `set_fail_at(n)`
  connection fault injection and hit/path/body capture.
- **FaultyFetcher** — pipeline-level `Fetcher`: per-URL delay table,
  fail-at-N (once / always), URL-convention outcomes (`/404`/`/500` →
  non-2xx).
- **McpDriver** — spawns the *real* `mpsc-mcp` binary over stdio with a
  temp `BP_DB`; `raw/call/tool/tool_full/notify/shutdown`; stderr captured
  as a Vec (the stdout-hygiene test reads it).
- **temp_store / dead_summarizer / wait_until / drain_all** — helpers.

No Python, no external fixtures (the head2head bench is the only Python
left, and it's a bench, not a test).

## The lesson → test map

| SQLite lesson (`bridge-research/sqlite-testing-strategy.md`) | Where it lands |
|---|---|
| **Determinism first** — assert state, counters, order; wall clocks only as deadlock guards, never as measurements | Every test asserts counters/report fields/order; `wait_until` polls *state*, never sleeps-then-hopes; deadlines (10–25 s) only fail a stuck test |
| **Anomaly / fault-injection loops** — rig fault point N, loop until clean, fail-once *and* fail-always | `anomaly.rs`: `fetch_fault_loop_fail_once` / `_fail_always`, `http_fetch_fault_loop_fail_once` (real sockets through `MockHttp::set_fail_at`), `store_fault_loop_fail_once` / `_fail_always` (injected `put` failure publishes the digest anyway; `get_payload` misses only the failed job) |
| **Harness in the repo** | `tests/common/mod.rs` — in-process mock + driver, no Python |
| **Tests are the spec** — "a bug is not fixed until a test exhibits it" | `spec_conformance.rs`: poll/cancel report-field contracts, exhaustion invariant, `get_payload` retrieval (the spec-01 gap), store status mapping + REPLACE contract, stdio surface (−32700, −32601, ping, silent notifications, version echo/fallback, every tool-error path, max_chars truncation, stdout hygiene) |
| **Resource-leak tracking** — count live resources on every run | `three_generations_no_worker_leak`, `cancel_mid_flight_race` via `Counters.live_workers` — **these found two real bugs on the first run** (below) |
| **Track resources on every run / conservation** | `counter_conservation_across_churn`: at quiescence `enqueued == completed + cancelled + queued + running + buffered`, re-checked across enqueue/cancel churn |
| **Mutation testing** | `tools/mutation_test.py` — 10 single-site mutations, results below |
| **Regression corpus / boundaries** | `boundaries.rs` — one test per boundary: ring cap 1, K=1 strict serialization (the FIFO-order pin), `wait_ms=0` pure try_recv, `max_items=1`, digest word-boundary rule both sides, empty body, body cap both sides, empty enqueue, 40-job backpressure churn, monotonic job ids |

## The two real bugs the suite found (first run)

Both found by the leak-tracking test, both in `src/pipeline.rs`, both
invisible to the pre-existing tests:

1. **Late-worker binding race.** The generation token was cloned at
   `worker_loop` *entry*, not at spawn. A worker task spawned before a
   `cancel()` but first *polled* after the token swap cloned the **new**
   token — it joined the live generation, parked on it, and lingered:
   `live_workers` never returned to 0 (and the pool was momentarily
   over-subscribed). Under load this flaked; solo it passed in 0.06 s.
   Fix: bind the token at spawn (`enqueue` clones it once and hands it to
   each `worker_loop(token)`).

2. **Notify waker-None missed wake.** `Notified::enable()` registers by
   polling with `ctx: None`, so the waiter enters the list with
   **`waker = None`** (tokio 1.55 `notify.rs`: the waker is only cloned
   when `ctx` is `Some`). `inner_notify_waiters` pops every waiter off the
   list but pushes it into the wake list only `if let Some(waker)` — a
   waker-None waiter is **removed without waking**. A worker that slipped
   through that window parked forever: no wake, no exit. Fix: the park is
   now `tokio::select! { _ = notified => {}, _ = token.cancelled() => {} }`
   — the token arm is the same mechanism the mid-flight select already used
   reliably, so the park is cancel-proof regardless of Notify internals.
   The loop top re-checks the token either way.

Both are the class of bug the SQLite doc says anomaly loops + resource
tracking exist to catch: deterministic-ish under contention, invisible
solo, silent without a counter that watches workers.

## Determinism rules (house style)

- Assert **state**: counters (`queued/running/buffered/completed/cancelled/
  live_workers`), report fields, `job_id`/url/status of drained items,
  order where the contract pins it (K=1 FIFO).
- Never assert wall-clock durations. `elapsed_ms` appears only as "is
  Some" — never a range.
- `wait_until(timeout, cond)` polls *state* at 10 ms; the timeout is a
  deadlock guard (10–25 s), never a measurement.
- Fault loops: rig point N, assert the outcome *shape* (which job failed,
  which succeeded), never which thread ran it.
- Delays in `FaultyFetcher` exist to **order events** (a job mid-fetch
  while cancel lands), not to measure speed.

## Conservation invariant + the cancel race note

`counter_conservation_across_churn` holds
`enqueued == completed + cancelled + queued + running + buffered` at
quiescence, across enqueue/cancel churn.

Known bounded race (documented, not chased): a worker publishing a result
*between* cancel's in-flight snapshot and its ring flush double-counts
once per cancel — the job lands in both `cancelled_in_flight` and the ring.
The test cancels inside the fetch window (deterministic); the race is
bounded by 1/cancel and self-heals at the next poll.

## Mutation results

`python tools/mutation_test.py` — one site per mutation, run
lib+anomaly+boundaries+http_fetch+spec_conformance, restore.

| # | Mutation | Result | Killed by |
|---|----------|--------|-----------|
| M1 | `queued.fetch_sub(1→0)` on claim | KILLED | cancel_stops_generation_and_respawns, out_of_order_arrival, ring_backpressure_parks_producers, counter_conservation, cancel_mid_flight |
| M2 | `old_token.cancel()` removed | KILLED | cancel_stops_generation, three_generations_no_worker_leak, cancel_mid_flight, conservation, job_ids |
| M3 | `pop_front→pop_back` (LIFO backlog) | KILLED | fault loops ×3, workers_one_strictly_serial, poll_report_field_contract |
| M4 | `buffered.fetch_sub(1→0)` on drain | KILLED | out_of_order_arrival, conservation, mixed_outcomes, three_generations, big_batch_churn |
| M5 | `is_cancelled()→false` in claim loop | KILLED | cancel_stops_generation, three_generations, cancel_mid_flight, conservation, job_ids |
| M6 | digest word rule `space>0` | KILLED | digest_word_boundary_rule |
| M7 | content-type gate always-strip | KILLED | content_type_gating |
| M8 | body cap `> cap → >= cap` | KILLED | body_cap_both_sides |
| M9 | `INSERT OR REPLACE → INSERT` | KILLED | store_status_mapping |
| M10 | cancel flushed counter → 0 | KILLED | cancel_report_accounting |

**10/10 killed, zero survivors.** M1/M4 take ~170 s (a mutated counter
hangs a `wait_until` into its long deadlock guard before failing); the rest
~15 s. Note M7's feedback loop: the collapse_ws branch (non-html content
types) had no test until the kill demanded one — `/ctjson`
(application/json) was added to the mock to catch it, exactly the
mutation-testing loop the SQLite doc describes.

## Suite inventory

- `tests/anomaly.rs` (11) — fault loops ×5, summarizer dead/success ×2,
  cancel race, generation leak ×1, conservation ×1, mixed outcomes ×1.
- `tests/boundaries.rs` (11) — ring cap, K=1, wait_ms=0, max_items=1,
  digest rule ×2, empty body, body cap, empty enqueue, churn, job ids.
- `tests/http_fetch.rs` (5) — content-type gating (incl. json collapse
  branch), non-2xx discard, connection error, mid-body chunk error,
  slow fixture full stack.
- `tests/spec_conformance.rs` (10) — report contracts ×3, retrieval ×2,
  protocol ×2, tool errors ×1, stdout hygiene ×1.
- `tests/stdio_smoke.rs` (1) — pre-existing lifecycle smoke.
- lib unit (7) — pre-existing strip/digest/poll/cancel/backpressure.