# mpsc-mcp — driving protocol for the chat model

This server exists so the chat model never blocks on I/O. The loop, in order:

1. **Enqueue once.** `enqueue_downloads(urls, task_prompt?, workers?)` — any
   count; returns `{queued, status:"running"}` immediately. The pool
   (default 16 workers — `BP_WORKERS` env or the per-enqueue `workers`
   override) fetches in parallel; results land in a bounded ring (cap 32)
   and drain **out of order**. Adding URLs to a running queue is fine —
   `workers` re-sizes the live pool (extra tasks spawn immediately; fewer
   retire surplus tasks after their current job).
2. **Poll in micro-batches.** `poll_completed(max_items=10..20, wait_ms=500..1500)`
   between turns. Each item is `{job_id, url, status, http_status, bytes,
   elapsed_ms, digest}`. A poll waits only for the *first* item and then
   takes whatever else is already buffered — expect several small batches on
   trickle arrival; that is normal, not a bug. The response also carries
   **`heartbeats`** — the push-model observability channel (taskrunner's
   `tasks$` analogue): one `{seq, job_id, url, event, text}` per task
   lifecycle event since the last poll. `text` is a ready-to-print
   `task#N started <url>` line, so each task announces itself the moment it
   claims — the pipeline *feels* faster. They're buffered separately from the
   result ring, so they never eat `max_items` slots (perceived responsiveness,
   `bridge-research/throughput-vs-responsiveness.md` §8).
3. **Read digests, not payloads.** Digests are ≤1200 chars. Call
   `get_payload(job_id)` only when a digest is not enough — full text lives
   in SQLite and every poll/get response costs context tokens.
4. **Cancel on answer.** The moment a digest (or payload) answers the
   question: `cancel_queue(reason)` and answer the user. In-flight fetches
   abort, the backlog drops, unread ring slots flush. Do not drain the
   remaining 986 jobs "for completeness" — the whole point is that they
   never enter the context window.
5. **Next enqueue respawns.** After a cancel, the pool is parked; the next
   `enqueue_downloads` starts a fresh generation.

Status fields: `remaining_in_flight` = queued + running (work not yet
drainable); `buffered_in_ring` = completed, unread; `completed_total` =
lifetime. `remaining_in_flight == 0 && buffered_in_ring == 0` → the queue is
exhausted; stop polling.

Operational notes:

- stdout is JSON-RPC framing; **all logs go to stderr** (Strata child
  process hygiene).
- **True-push notifier.** Heartbeats are mirrored onto a channel and emitted as
  `notifications/message` frames on stdout (the push path, `set_notify_tx`).
  Strata's current MCP client (`dsh-mcp-client`) wires only `tools/list_changed`
  and drops every other notification, so the **poll-field (`heartbeats`) is the
  delivery that works today**; the frames are forward-compatible — they flow the
  moment a client surfaces them. `throughput-vs-responsiveness.md` §8.
- Worker-level summarization activates only when `BP_SUMMARIZER_URL` is set
  (e.g. a llama.cpp server slot); otherwise digests are plain previews.
- `task_prompt` steers summarization per enqueue — state what the reader
  cares about ("find the Tricorn connection", "extract pricing terms").
- Failure modes worth knowing: a fetch error still publishes (`status:
  "error"`), a non-2xx publishes (`status: "http"`, body discarded). Neither
  stalls the queue.
- **Tests:** `cargo test` — 76 tests, in-process harness
  (`tests/common/mod.rs`), plus an end-to-end stdio smoke driving the real
  binary (handshake, the 8-tool list, out-of-order drain, SQLite offload,
  cancel/respawn, `enqueue_tree` DOI/URL dedup). `TESTS.md` maps each SQLite
  testing lesson to its test, documents the two real bugs the leak test found
  on first run (late-worker token binding; Notify waker-None missed wake), and
  records mutation results (`tools/mutation_test.py`).
- **Pool size:** default 16 (`BP_WORKERS`); per-enqueue `workers` overrides
  for the generation that enqueue spawns. Chosen by sweep
  (`tools/worker_sweep.py`): 10→16 is +77% throughput with p95 27–34 ms;
  ring 32 = 2× headroom over 16 workers. Sweep table in TESTS.md.

## Dynamic task tree (spec §6)

A flat URL list grows into a tree discovered at runtime. **The orchestrator is
the primary expansion site**: read the digests, extract the citations, enqueue
the next wave. `enqueue_downloads` gains crawl params that arm this:

- `on_error` — error policy. `continue`: a failed fetch publishes as an item
  and the queue goes on (the default). `fail_fast`: the first error stops the
  generation (the ring keeps the error so it drains). `tripwire`: pause *in
  place* once `tripwire_errors` errors accumulate — opt-in for crawl-shaped
  jobs, so one bad page doesn't cascade.
- `max_depth` / `max_children` — the crawl-local budget (model-decided depth
  cap; total children). One budget governs the whole crawl, reset per
  generation.
- `dedupe` — arm the per-crawl seen-set (keyed on DOI **and** URL) so
  re-enqueued citations don't re-fetch. Reset by `cancel_queue`.

Every error item carries an `error: { error_message }` carrier. The task puts
what it wants in it; *you* classify (incidental / transient / systemic) by
reading the message — a 404 is incidental, a timeout transient, an auth wall
systemic.

Monitoring and suspension:

- `poll_until(when, errors_at_least?, max_items?, wait_ms?)` — condition-based
  wake (`errors` / `drained` / `any_item`) instead of polling in a loop while
  you wait for a tripwire or the crawl to finish.
- `pause_queue(reason?)` / `resume_queue` — suspend the generation **in place**
  (workers park at job boundaries, a running crawl suspends its generator, the
  backlog holds) and resume exactly where it stopped. Suspend, not cancel.

Two expansion paths, one machinery. The **orchestrator-driven** path (above) is
`enqueue_downloads` with the crawl params: *you* read the digests, extract the
citations, and enqueue the next wave — a model round-trip per wave. The
**runner-driven** path is `enqueue_tree(items[], on_error?, max_depth?,
max_children?, tripwire_errors?)`: hand it a wave of `{url, doi?, depth?}`
children and a background drain pulls each one, dedupes against the seen-set,
respects the budget, and pushes survivors into the backlog with no model
round-trip. Use it for a declared/headless crawl you want the runner to drive.

Under the hood a generator is a manual state machine (`impl Iterator` —
pull-based, suspension state preserved between yields) drained by a background
task (`spawn_crawl`) that dedupes against the seen-set, respects the budget,
and pushes children into the backlog; `enqueue_tree` is the tool surface over
that drain, and `spawn_crawl` always forces `dedupe` on. 12 tests in
`tests/task_tree.rs` + an end-to-end DOI/URL dedup proof over stdio in
`tests/stdio_smoke.rs`.