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
   trickle arrival; that is normal, not a bug.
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
- Worker-level summarization activates only when `BP_SUMMARIZER_URL` is set
  (e.g. a llama.cpp server slot); otherwise digests are plain previews.
- `task_prompt` steers summarization per enqueue — state what the reader
  cares about ("find the Tricorn connection", "extract pricing terms").
- Failure modes worth knowing: a fetch error still publishes (`status:
  "error"`), a non-2xx publishes (`status: "http"`, body discarded). Neither
  stalls the queue.
- **Tests:** `cargo test` — 49 tests, in-process harness
  (`tests/common/mod.rs`). `TESTS.md` maps each SQLite testing lesson to its
  test, documents the two real bugs the leak test found on first run
  (late-worker token binding; Notify waker-None missed wake), and records
  mutation results (`tools/mutation_test.py`).
- **Pool size:** default 16 (`BP_WORKERS`); per-enqueue `workers` overrides
  for the generation that enqueue spawns. Chosen by sweep
  (`tools/worker_sweep.py`): 10→16 is +77% throughput with p95 27–34 ms;
  ring 32 = 2× headroom over 16 workers. Sweep table in TESTS.md.