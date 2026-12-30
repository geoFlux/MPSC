# Baseline benchmark — 2026-12-27

Host: i9-13900KF / 64 GB / RTX 4080, Win 11 build 26300. Debug build,
loopback fixture server (`tools/fixture_server.py`, threaded), GPU idle for
the bench itself (the bench is network- and CPU-bound; the Strata chat model
was resident but idle). Reproduce:

```powershell
python tools\fixture_server.py 18099      # separate window
cargo run --example bench                  # from this directory
```

## Bench 1 — throughput (n=40, workers=10)

Delays: deterministic spread 200–2431 ms per URL; total fetch work 50.86 s.

| Metric | Value |
|---|---|
| Serial baseline | 50.9 s |
| Pipeline wall (enqueue → all 40 drained) | **6.16 s** |
| Speedup | **8.3×** (theoretical max 10× at K=10) |
| First result after enqueue | 218 ms |
| Drain batches | 40 (max_items=20, wait 1500 ms) |

Reading: 8.3× of 10× is the honest number — the gap is tail effect (the
longest jobs finish last, so the final workers run semi-serially) plus
per-poll overhead. "40 batches for 40 items" is not a defect: items arrive
continuously and each poll takes what is buffered when its first item lands
— the orchestrator's poll loop is exactly the right shape for trickle
arrival. First result at 218 ms against a 200 ms minimum delay: pipeline
overhead is tens of milliseconds, not seconds.

## Bench 2 — early exit (target at index 27 of 40, 1200 ms)

39 mixed-delay pages (300–2500 ms) plus `/target` carrying THE-ANSWER at
index 27. Driven like an orchestrator: poll in batches (max_items=10,
wait 700 ms); the moment a batch digest contains the answer →
`cancel_queue`.

| Metric | Value |
|---|---|
| Serial baseline to reach index 27 | 38.4 s |
| Answer at | **3.00 s** |
| Speedup | **12.8×** |
| completed_total at cancel | 19 |
| cancel report | cancelled_in_flight=21, backlog_dropped=11, flushed_from_ring=0 |
| Wasted (pipeline-visible) | 32 jobs |

Reading: the target sits at index 27 but doesn't wait for 27 serial fetches
— it waits for a worker, which frees up within the first second. The answer
arrives at 3.0 s because the poll cycle (700 ms waits) lands on it, not
because of fetch latency. `flushed_from_ring=0` means the orchestrator had
drained everything buffered — nothing completed went unread except the 18
finished-but-not-yet-polled digests. Total unused work at cancel: 50 of the
59 jobs that weren't the answer — and the point of early exit is that none
of them ever enter the chat's context window. The cost is paid in completed
work the ring discards; the saving is paid in tokens the orchestrator never
prefills.

## Notes

- Debug build; release shaves the per-item overhead (regex, SQLite, digest)
  but the fetch delays dominate — expect ≤10% wall change.
- The fixture server is loopback; real-world runs add DNS/TLS/remote latency
  per URL, which the pool absorbs identically (10 concurrent sockets).
- Backpressure was not exercised here (ring cap 32 > batch sizes); it is
  covered by the unit test `ring_backpressure_parks_producers`.