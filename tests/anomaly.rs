//! Anomaly testing — SQLite lesson §3: "It is (relatively) easy to build an
//! SQL database engine that behaves correctly on well-formed inputs on a
//! fully functional computer. It is more difficult to build a system that
//! responds sanely to invalid inputs and continues to function following
//! system malfunctions."
//!
//! Rig the fault point — fetch, store, summarizer, cancel race — and verify
//! the pipeline responds sanely: the job still publishes, the queue still
//! exhausts, the counters still conserve, no worker leaks. Fault-injection
//! loops run fail-once (the Nth attempt fails, then recovers) and
//! fail-always (every attempt from N onward), the SQLite instrumented-
//! malloc shape.

mod common;

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use common::{
    dead_summarizer, drain_all, make_pipe, temp_store, wait_until, FaultyFetcher, MockHttp,
};
use mpsc_mcp::fetch::{HttpConfig, HttpFetcher, Summarizer};
use mpsc_mcp::pipeline::JobStatus;

fn urls(n: usize, prefix: &str) -> Vec<String> {
    (0..n).map(|i| format!("{prefix}{i}")).collect()
}

fn counter_sum(p: &Arc<mpsc_mcp::pipeline::Pipeline<impl mpsc_mcp::pipeline::Fetcher + 'static>>) -> usize {
    let c = p.counters();
    c.completed.load(Ordering::SeqCst)
        + c.cancelled.load(Ordering::SeqCst)
        + c.queued.load(Ordering::SeqCst)
        + c.running.load(Ordering::SeqCst)
        + c.buffered.load(Ordering::SeqCst)
}

// ------------------------------------------------- fetch fault injection

/// SQLite's OOM loop, restated: rig the Nth operation to fail, run, check,
/// N++ — until the whole range is covered. K=1 and zero delays make the
/// attempt order deterministic: attempt n lands on job id n-1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fetch_fault_loop_fail_once() {
    for n in 1..=4 {
        let f = FaultyFetcher::new();
        f.set_fail_at(n, false);
        let p = make_pipe(f, 1, 8, None, None);
        p.enqueue(urls(4, "job"), None).await;
        let items = drain_all(&p, Duration::from_secs(20)).await;
        assert_eq!(items.len(), 4, "n={n}: queue must exhaust despite the fault");
        let errors: Vec<_> = items
            .iter()
            .filter(|i| i.status == JobStatus::Error)
            .collect();
        assert_eq!(errors.len(), 1, "n={n}: exactly one job errors");
        assert_eq!(errors[0].job_id, (n - 1) as i64, "n={n}: error at attempt position");
        assert!(
            errors[0].digest.contains("injected fetch failure"),
            "n={n}: digest carries the fault: {}",
            errors[0].digest
        );
        assert_eq!(
            items.iter().filter(|i| i.status == JobStatus::Ok).count(),
            3,
            "n={n}: the other three recover"
        );
    }
}

/// Fail-always mode: every fetch from attempt 1 onward fails. The queue
/// must still exhaust — error statuses publish, nothing stalls.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fetch_fault_loop_fail_always() {
    let f = FaultyFetcher::new();
    f.set_fail_at(1, true);
    let p = make_pipe(f, 2, 8, None, None);
    p.enqueue(urls(4, "job"), None).await;
    let items = drain_all(&p, Duration::from_secs(20)).await;
    assert_eq!(items.len(), 4, "fail-always must still exhaust");
    assert!(items.iter().all(|i| i.status == JobStatus::Error));
}

/// The same loop through real sockets: HttpFetcher against MockHttp with
/// `set_fail_at(N)` closing the Nth connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_fetch_fault_loop_fail_once() {
    for n in 1..=3 {
        let mock = MockHttp::start().await;
        let fetcher = HttpFetcher::new(HttpConfig {
            timeout: Duration::from_secs(10),
            user_agent: "mpsc-mcp-test".into(),
            max_body_bytes: 1024 * 1024,
            pool_max_idle_per_host: 4,
        });
        let p = make_pipe(fetcher, 1, 8, None, None);
        mock.set_fail_at(n);
        p.enqueue(
            vec![mock.url("/ok"), mock.url("/ok"), mock.url("/ok")],
            None,
        )
        .await;
        let items = drain_all(&p, Duration::from_secs(25)).await;
        assert_eq!(items.len(), 3, "n={n}: socket fault must not stall");
        let errors: Vec<_> = items
            .iter()
            .filter(|i| i.status == JobStatus::Error)
            .collect();
        assert_eq!(errors.len(), 1, "n={n}: exactly one connection-error job");
        assert_eq!(errors[0].job_id, (n - 1) as i64, "n={n}");
        assert!(
            errors[0].digest.starts_with("fetch error:"),
            "n={n}: {}",
            errors[0].digest
        );
    }
}

// ------------------------------------------------- store fault injection

/// `Store::set_put_fail_at` — the SQLite instrumented-malloc shape applied
/// to the offload path. A failed put must NOT stall the job: the digest
/// still publishes (the pipeline logs and continues); only the payload
/// retrieval degrades. K=1 makes put order = job-id order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_fault_loop_fail_once() {
    for n in 1..=4 {
        let store = temp_store(&format!("sloop{n}"));
        store.set_put_fail_at(n, false);
        let p = make_pipe(FaultyFetcher::new(), 1, 8, Some(Arc::clone(&store)), None);
        p.enqueue(urls(4, "job"), None).await;
        let items = drain_all(&p, Duration::from_secs(20)).await;
        assert_eq!(
            items.len(), 4,
            "n={n}: put failure publishes the digest anyway"
        );
        assert!(items.iter().all(|i| i.status == JobStatus::Ok), "n={n}");
        for jid in 0..4i64 {
            let got = store.get(jid).await.unwrap();
            if jid == (n - 1) as i64 {
                assert!(got.is_none(), "n={n}: job {jid} should have missed its put");
            } else {
                assert!(got.is_some(), "n={n}: job {jid} should be stored");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_fault_loop_fail_always() {
    let store = temp_store("sloop-always");
    store.set_put_fail_at(1, true);
    let p = make_pipe(FaultyFetcher::new(), 2, 8, Some(Arc::clone(&store)), None);
    p.enqueue(urls(4, "job"), None).await;
    let items = drain_all(&p, Duration::from_secs(20)).await;
    assert_eq!(items.len(), 4, "fail-always: digests still publish");
    for jid in 0..4i64 {
        assert!(
            store.get(jid).await.unwrap().is_none(),
            "job {jid} payload absent"
        );
    }
}

// ------------------------------------------------- summarizer faults

/// Summarizer aimed at a dead port: connect refused → `summarize()` →
/// None → plain-digest fallback. The job must still publish.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn summarizer_dead_port_falls_back_to_plain_digest() {
    let p = make_pipe(
        FaultyFetcher::new(),
        2,
        8,
        None,
        Some(dead_summarizer()),
    );
    p.enqueue(urls(3, "job"), Some("find the tricorn connection".into()))
        .await;
    let items = drain_all(&p, Duration::from_secs(30)).await;
    assert_eq!(items.len(), 3, "dead summarizer must not stall the pool");
    assert!(
        items.iter().all(|i| !i.digest.contains("— preview —")),
        "plain digest fallback"
    );
}

/// Summarizer against the in-process mock (OpenAI-compatible JSON): the
/// digest is summary + preview section, and the captured request body
/// carries the task prompt (steering contract).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn summarizer_success_and_task_steering() {
    let mock = MockHttp::start().await;
    let sum = Arc::new(Summarizer::new(
        &mock.base,
        "mock-model",
        200,
        2,
        "mpsc-mcp-test",
    ));
    let p = make_pipe(FaultyFetcher::new(), 2, 8, None, Some(sum));
    p.enqueue(
        urls(2, "job"),
        Some("find the Tricorn connection".into()),
    )
    .await;
    let items = drain_all(&p, Duration::from_secs(20)).await;
    assert_eq!(items.len(), 2);
    for i in &items {
        assert!(
            i.digest.starts_with("SUMMARY-X"),
            "summary prefix: {}",
            i.digest
        );
        assert!(i.digest.contains("— preview —"), "preview section: {}", i.digest);
    }
    let body = mock.last_body.lock().unwrap().clone();
    assert!(
        body.contains("Tricorn connection"),
        "task_prompt steers the system message: {body}"
    );
    assert!(body.contains("TASK:"), "TASK section present: {body}");
}

// ------------------------------------------------- cancel / generation races

/// Cancel lands while two workers are mid-fetch (condition-wait on counter
/// state, not a sleep): the report accounts every job, workers observe the
/// cancelled token and exit (`live_workers` → 0), and a fresh enqueue
/// respawns the pool.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_mid_flight_race() {
    let mut f = FaultyFetcher::new();
    for i in 0..6 {
        f = f.with(&format!("job{i}"), 1200);
    }
    let p = make_pipe(f, 2, 32, None, None);
    p.enqueue(urls(6, "job"), None).await;
    assert!(
        wait_until(Duration::from_secs(10), || {
            let c = p.counters();
            c.running.load(Ordering::SeqCst) == 2 && c.queued.load(Ordering::SeqCst) == 4
        })
        .await,
        "2 running + 4 queued before cancel"
    );
    let rep = p.cancel(Some("mid-flight race".into())).await;
    assert_eq!(rep.cancelled_in_flight, 6, "2 running + 4 queued");
    assert_eq!(rep.backlog_dropped, 4);
    assert_eq!(rep.flushed_from_ring, 0);
    assert_eq!(rep.completed_total, 0);
    // Workers observe the cancelled token and exit — no leak.
    assert!(
        wait_until(Duration::from_secs(10), || {
            p.counters().live_workers.load(Ordering::SeqCst) == 0
        })
        .await,
        "workers exited after cancel"
    );
    // Fresh generation respawns.
    p.enqueue(vec!["z".to_string()], None).await;
    let items = drain_all(&p, Duration::from_secs(15)).await;
    assert_eq!(items.len(), 1, "respawned pool processes the new job");
    assert_eq!(items[0].url, "z");
}

/// Three full generations (enqueue → drain → cancel) with a leak check
/// after each: SQLite's resource-leak tracking, applied to worker tasks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_generations_no_worker_leak() {
    let p = make_pipe(FaultyFetcher::new(), 3, 8, None, None);
    for generation in 0..3 {
        p.enqueue(urls(2, &format!("g{generation}")), None).await;
        let items = drain_all(&p, Duration::from_secs(20)).await;
        assert_eq!(items.len(), 2, "generation {generation}");
        let rep = p.cancel(Some(format!("gen{generation} done"))).await;
        assert_eq!(rep.flushed_from_ring, 0, "generation {generation}: ring already drained");
        let exited = wait_until(Duration::from_secs(10), || {
            p.counters().live_workers.load(Ordering::SeqCst) == 0
        })
        .await;
        if !exited {
            let c = p.counters();
            eprintln!(
                "LEAK gen {generation}: live={} queued={} running={} buffered={} completed={} cancelled={}",
                c.live_workers.load(Ordering::SeqCst),
                c.queued.load(Ordering::SeqCst),
                c.running.load(Ordering::SeqCst),
                c.buffered.load(Ordering::SeqCst),
                c.completed.load(Ordering::SeqCst),
                c.cancelled.load(Ordering::SeqCst),
            );
        }
        assert!(exited, "generation {generation}: all workers exited");
    }
    let c = p.counters();
    assert_eq!(c.completed.load(Ordering::SeqCst), 6);
    assert_eq!(c.queued.load(Ordering::SeqCst), 0);
    assert_eq!(c.running.load(Ordering::SeqCst), 0);
    assert_eq!(c.buffered.load(Ordering::SeqCst), 0);
    assert_eq!(c.live_workers.load(Ordering::SeqCst), 0);
}

// ------------------------------------------------- counter conservation

/// The conservation invariant, SQLite's "track resources on every run"
/// applied to job accounting:
///
/// `enqueued == completed + cancelled + queued + running + buffered`
///
/// held across a cancel/respawn churn. Cancel lands inside the fetch
/// window (300 ms delays, condition-wait on `running == 2`) so no publish
/// races the ring flush; at quiescence the identity must be exact.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn counter_conservation_across_churn() {
    let mut f = FaultyFetcher::new();
    for i in 0..10 {
        f = f.with(&format!("job{i}"), 300);
    }
    let p = make_pipe(f, 2, 3, None, None);
    p.enqueue(urls(10, "job"), None).await;
    assert!(
        wait_until(Duration::from_secs(10), || {
            p.counters().running.load(Ordering::SeqCst) == 2
        })
        .await
    );
    let cancel = p.cancel(Some("churn".into())).await;
    assert_eq!(cancel.completed_total, 0, "cancel landed before any publish");
    assert_eq!(cancel.cancelled_in_flight, 10);
    assert!(
        wait_until(Duration::from_secs(10), || {
            p.counters().live_workers.load(Ordering::SeqCst) == 0
        })
        .await,
        "workers exited"
    );
    assert_eq!(counter_sum(&p), 10, "generation 1 conserved");

    // Second generation: five fast jobs drain to exhaustion.
    p.enqueue(urls(5, "n"), None).await;
    let items = drain_all(&p, Duration::from_secs(20)).await;
    assert_eq!(items.len(), 5);
    assert_eq!(counter_sum(&p), 15, "both generations conserved");
    let c = p.counters();
    assert_eq!(c.completed.load(Ordering::SeqCst), 5);
    assert_eq!(c.cancelled.load(Ordering::SeqCst), 10);
}

// ------------------------------------------------- mixed outcomes at scale

/// AGENTS.md failure-mode contract at scale: "a fetch error still
/// publishes (status: error), a non-2xx publishes (status: http, body
/// discarded). Neither stalls the queue." Twelve jobs — 6 ok, 2 fetch
/// errors, 2× 404, 2× 500 — ring cap 4 forces backpressure churn while
/// mixed statuses flow through.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_outcomes_no_stall() {
    let mut us: Vec<String> = Vec::new();
    for i in 0..6 {
        us.push(format!("job{i}"));
    }
    for i in 0..2 {
        us.push(format!("job/err{i}"));
    }
    for i in 0..2 {
        us.push(format!("job/404-{i}"));
    }
    for i in 0..2 {
        us.push(format!("job/500-{i}"));
    }
    let p = make_pipe(FaultyFetcher::new(), 3, 4, None, None);
    p.enqueue(us, None).await;
    let items = drain_all(&p, Duration::from_secs(25)).await;
    assert_eq!(items.len(), 12, "every outcome publishes — nothing stalls");
    assert_eq!(
        items.iter().filter(|i| i.status == JobStatus::Ok).count(),
        6
    );
    assert_eq!(
        items.iter().filter(|i| i.status == JobStatus::Error).count(),
        2
    );
    let h404 = items
        .iter()
        .filter(|i| i.status == JobStatus::Http && i.http_status == Some(404))
        .count();
    let h500 = items
        .iter()
        .filter(|i| i.status == JobStatus::Http && i.http_status == Some(500))
        .count();
    assert_eq!(h404, 2);
    assert_eq!(h500, 2);
    assert!(
        items
            .iter()
            .find(|i| i.status == JobStatus::Error)
            .unwrap()
            .digest
            .contains("url-convention error")
    );
    // Exhaustion contract: the queue reports itself done.
    let rep = p.poll(10, 120).await;
    assert_eq!(rep.remaining_in_flight, 0);
    assert_eq!(rep.buffered_in_ring, 0);
    assert_eq!(rep.completed_total, 12);
}