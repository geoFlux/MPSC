//! Boundary-value tests — SQLite lesson §4.3: "push SQLite right to the
//! edge of its defined limits and verify that it performs correctly for
//! all allowed values. Additional tests go beyond the defined limits and
//! verify that SQLite correctly returns errors." Both sides of every
//! boundary, like the `testcase()` macros.

mod common;

use std::sync::atomic::Ordering;
use std::time::Duration;

use common::{drain_all, make_pipe, wait_until, FaultyFetcher, MockHttp};
use mpsc_mcp::fetch::{HttpConfig, HttpFetcher, make_digest};
use mpsc_mcp::pipeline::JobStatus;

fn urls(n: usize, prefix: &str) -> Vec<String> {
    (0..n).map(|i| format!("{prefix}{i}")).collect()
}

// ------------------------------------------------------------- ring cap

/// Ring cap 1 — the minimum (channel(M.max(1))). K=3, four jobs: workers
/// park on a one-slot ring; the drain loop must release every job without
/// deadlock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ring_cap_one_serializes() {
    let mut f = FaultyFetcher::new();
    for i in 0..4 {
        f = f.with(&format!("job{i}"), 20);
    }
    let p = make_pipe(f, 3, 1, None, None);
    p.enqueue(urls(4, "job"), None).await;
    let items = drain_all(&p, Duration::from_secs(25)).await;
    assert_eq!(items.len(), 4, "ring of one still drains everything");
    let mut ids: Vec<i64> = items.iter().map(|i| i.job_id).collect();
    ids.sort();
    assert_eq!(ids, vec![0, 1, 2, 3]);
}

/// K=1 — the minimum pool. Arrival order must equal claim order (also the
/// kill for a `pop_back` mutation of the backlog).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workers_one_strictly_serial() {
    let p = make_pipe(FaultyFetcher::new(), 1, 8, None, None);
    p.enqueue(vec!["a".into(), "b".into(), "c".into()], None).await;
    let items = drain_all(&p, Duration::from_secs(20)).await;
    let order: Vec<&str> = items.iter().map(|i| i.url.as_str()).collect();
    assert_eq!(order, vec!["a", "b", "c"], "K=1 claims in backlog order");
}

// ------------------------------------------------------------- poll args

/// wait_ms=0 is the pure try_recv path (main.rs schema minimum). Both
/// sides: empty ring → immediate empty report; one buffered → returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wait_ms_zero_is_pure_try_recv() {
    let p = make_pipe(FaultyFetcher::new(), 1, 8, None, None);
    // Empty side.
    let rep = p.poll(10, 0).await;
    assert_eq!(rep.drained, 0);
    // Non-empty side.
    p.enqueue(vec!["j".into()], None).await;
    assert!(
        wait_until(Duration::from_secs(15), || {
            p.counters().buffered.load(Ordering::SeqCst) == 1
        })
        .await
    );
    let rep = p.poll(10, 0).await;
    assert_eq!(rep.drained, 1);
    assert_eq!(rep.items[0].url, "j");
}

/// max_items=1 — one item per poll, even with three buffered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn max_items_one_per_poll() {
    let p = make_pipe(FaultyFetcher::new(), 1, 8, None, None);
    p.enqueue(vec!["a".into(), "b".into(), "c".into()], None).await;
    assert!(
        wait_until(Duration::from_secs(15), || {
            p.counters().completed.load(Ordering::SeqCst) == 3
        })
        .await
    );
    let mut total = 0;
    for _ in 0..3 {
        let rep = p.poll(1, 0).await;
        assert_eq!(rep.drained, 1, "max_items=1 drains exactly one");
        total += rep.drained;
    }
    assert_eq!(total, 3);
    let rep = p.poll(1, 0).await;
    assert_eq!(rep.drained, 0, "nothing left");
}

// ------------------------------------------------------------- digest rule

/// The word-boundary cut rule, both sides (kills a `space > 0` mutation):
/// a space in the FIRST half of the window keeps the cut at max_chars
/// (mid-word); a space in the SECOND half moves the cut to the space.
#[test]
fn digest_word_boundary_rule() {
    let cap = 100;
    // Space at 40 (< cap/2 = 50) → cut stays at 100 → body words appear.
    let first_half = format!("{} {} {}", "A".repeat(40), "B".repeat(200), "");
    let d1 = make_digest(&first_half, cap);
    assert!(d1.contains('B'), "space in first half → cut at cap, B's visible: {d1}");
    assert!(d1.chars().count() <= cap + 4, "digest near cap: {}", d1.chars().count());
    // Space at 60 (> cap/2 = 50) → cut at the space → no B's.
    let second_half = format!("{} {}", "A".repeat(60), "B".repeat(200));
    let d2 = make_digest(&second_half, cap);
    assert!(!d2.contains('B'), "space in second half → cut at space: {d2}");
    assert!(d2.starts_with(&"A".repeat(60)), "cut exactly at the space");
    assert!(d2.ends_with('…'));
}

/// Empty body boundary.
#[test]
fn digest_empty_body() {
    assert_eq!(make_digest("", 100), "(empty body)");
    assert_eq!(make_digest("   \n  ", 100), "(empty body)");
}

// ------------------------------------------------------------- body cap

/// MAX_BODY_BYTES boundary, both sides: a body of exactly `cap` bytes is
/// kept whole (no truncation marker); cap+1 truncates and marks. Kills a
/// `>=` mutation of the cap comparison.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn body_cap_both_sides() {
    let mock = MockHttp::start().await;
    let fetcher = HttpFetcher::new(HttpConfig {
        timeout: Duration::from_secs(10),
        user_agent: "mpsc-mcp-test".into(),
        max_body_bytes: 100,
        pool_max_idle_per_host: 4,
    });
    // Exactly cap.
    let p = make_pipe(fetcher, 1, 8, None, None);
    // Reuse one fetcher for both: enqueue both urls in one generation.
    p.enqueue(vec![mock.url("/big/100"), mock.url("/big/101")], None)
        .await;
    let items = drain_all(&p, Duration::from_secs(20)).await;
    assert_eq!(items.len(), 2);
    let exact = items.iter().find(|i| i.url.ends_with("/big/100")).unwrap();
    let over = items.iter().find(|i| i.url.ends_with("/big/101")).unwrap();
    assert_eq!(exact.bytes, Some(100), "exactly cap kept whole");
    assert!(
        !exact.digest.contains("truncated"),
        "no marker at exactly cap: {}",
        exact.digest
    );
    assert_eq!(over.bytes, Some(100), "cap+1 clipped to cap");
    assert!(
        over.digest.contains("[body truncated at byte cap]"),
        "marker past cap: {}",
        over.digest
    );
}

/// Empty 200 response → "(empty body)" digest through the real fetcher.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn empty_body_through_http() {
    let mock = MockHttp::start().await;
    let fetcher = HttpFetcher::new(HttpConfig {
        timeout: Duration::from_secs(10),
        user_agent: "mpsc-mcp-test".into(),
        max_body_bytes: 1024 * 1024,
        pool_max_idle_per_host: 4,
    });
    let p = make_pipe(fetcher, 1, 8, None, None);
    p.enqueue(vec![mock.url("/empty")], None).await;
    let items = drain_all(&p, Duration::from_secs(20)).await;
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].digest, "(empty body)");
    assert_eq!(items[0].status, JobStatus::Ok);
}

// ------------------------------------------------------------- batch edges

/// Empty enqueue: queued 0, pool respawns, nothing stalls.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn empty_enqueue_no_stall() {
    let p = make_pipe(FaultyFetcher::new(), 2, 8, None, None);
    let rep = p.enqueue(vec![], None).await;
    assert_eq!(rep.queued, 0);
    assert_eq!(rep.status, "running");
    let poll = p.poll(10, 120).await;
    assert_eq!(poll.drained, 0);
    assert_eq!(poll.remaining_in_flight, 0);
}

/// Scale beyond the ring: 40 jobs through a ring of 4 with K=4 — backpressure
/// churn, full drain, conservation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn big_batch_backpressure_churn() {
    let mut f = FaultyFetcher::new();
    for i in 0..40 {
        f = f.with(&format!("job{i}"), 5);
    }
    let p = make_pipe(f, 4, 4, None, None);
    let n = 40;
    p.enqueue((0..n).map(|i| format!("job{i}")).collect(), None).await;
    let items = drain_all(&p, Duration::from_secs(40)).await;
    assert_eq!(items.len(), 40, "every job published");
    let c = p.counters();
    assert_eq!(
        c.completed.load(Ordering::SeqCst)
            + c.queued.load(Ordering::SeqCst)
            + c.running.load(Ordering::SeqCst)
            + c.buffered.load(Ordering::SeqCst),
        40,
        "conservation at quiescence"
    );
}

// ------------------------------------------------------------- pool resize

/// `workers` override: spawn up to the requested size, report reflects the
/// effective pool, and a mid-generation grow spawns only the shortfall.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workers_param_spawns_up() {
    let p = make_pipe(FaultyFetcher::new(), 2, 8, None, None);
    let rep = p.enqueue_workers(urls(6, "job"), None, Some(5)).await;
    assert_eq!(rep.workers, 5);
    assert!(
        wait_until(Duration::from_secs(10), || {
            p.counters().live_workers.load(Ordering::SeqCst) == 5
        })
        .await,
        "5 live workers"
    );
    let items = drain_all(&p, Duration::from_secs(25)).await;
    assert_eq!(items.len(), 6);
    // Mid-generation grow: the pool is idle-parked at 5; a second enqueue
    // with workers=7 spawns the shortfall only.
    let rep2 = p.enqueue_workers(vec!["extra".into()], None, Some(7)).await;
    assert_eq!(rep2.workers, 7);
    assert!(
        wait_until(Duration::from_secs(10), || {
            p.counters().live_workers.load(Ordering::SeqCst) == 7
        })
        .await
    );
    let items2 = drain_all(&p, Duration::from_secs(20)).await;
    assert_eq!(items2.len(), 1);
}

/// Shrink: surplus workers retire at the top of their loop (after their
/// current job); the shrunk pool still drains everything, and cancel
/// afterwards still zeroes the pool.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workers_param_shrinks() {
    let p = make_pipe(FaultyFetcher::new(), 1, 8, None, None);
    p.enqueue_workers(urls(4, "a"), None, Some(4)).await;
    assert!(
        wait_until(Duration::from_secs(10), || {
            p.counters().live_workers.load(Ordering::SeqCst) == 4
        })
        .await
    );
    // Shrink to 1: three retire; the survivor drains all six jobs.
    p.enqueue_workers(urls(2, "b"), None, Some(1)).await;
    assert!(
        wait_until(Duration::from_secs(15), || {
            p.counters().live_workers.load(Ordering::SeqCst) == 1
        })
        .await,
        "shrunk to 1"
    );
    let items = drain_all(&p, Duration::from_secs(30)).await;
    assert_eq!(items.len(), 6);
    let rep = p.cancel(Some("done".into())).await;
    assert_eq!(rep.flushed_from_ring, 0);
    assert!(
        wait_until(Duration::from_secs(10), || {
            p.counters().live_workers.load(Ordering::SeqCst) == 0
        })
        .await
    );
}

/// No override → the configured size, reported and spawned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workers_default_from_cfg() {
    let p = make_pipe(FaultyFetcher::new(), 3, 8, None, None);
    let rep = p.enqueue(urls(2, "j"), None).await;
    assert_eq!(rep.workers, 3);
    assert!(
        wait_until(Duration::from_secs(10), || {
            p.counters().live_workers.load(Ordering::SeqCst) == 3
        })
        .await
    );
    let items = drain_all(&p, Duration::from_secs(20)).await;
    assert_eq!(items.len(), 2);
}

/// Job ids are monotonic across generations — the allocator never resets,
/// so `get_payload` ids stay unique for the life of the DB.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn job_ids_monotonic_across_generations() {
    let p = make_pipe(FaultyFetcher::new(), 2, 8, None, None);
    p.enqueue(vec!["a".into(), "b".into(), "c".into()], None).await;
    let items = drain_all(&p, Duration::from_secs(20)).await;
    assert_eq!(items.len(), 3);
    p.cancel(Some("gen swap".into())).await;
    assert!(
        wait_until(Duration::from_secs(10), || {
            p.counters().live_workers.load(Ordering::SeqCst) == 0
        })
        .await
    );
    p.enqueue(vec!["d".into(), "e".into()], None).await;
    let items2 = drain_all(&p, Duration::from_secs(20)).await;
    assert_eq!(items2.len(), 2);
    let all: Vec<i64> = items.iter().chain(items2.iter()).map(|i| i.job_id).collect();
    let mut sorted = all.clone();
    sorted.sort();
    // Arrival order within a generation is out of order (the ring drains
    // out of order); the contract is the id set: unique, never reset.
    assert_eq!(
        sorted,
        vec![0, 1, 2, 3, 4],
        "allocator never resets; ids unique across generations (arrival order: {all:?})"
    );
}