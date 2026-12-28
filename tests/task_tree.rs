//! §6 dynamic task tree — integration tests.
//!
//! Drives the real `Pipeline` (in-process) through the generator-driven
//! crawl (`spawn_crawl`), the seen-set, the budget, the error policies,
//! pause/resume, and `poll_until` — plus the MCP surface end-to-end via
//! `McpDriver`. Determinism first (assert state, not tight clocks);
//! deadlines are deadlock guards.

mod common;

use std::sync::atomic::Ordering;
use std::time::Duration;

use common::{drain_all, wait_until, FaultyFetcher, McpDriver, make_pipe};
use mpsc_mcp::pipeline::{JobStatus, PollCondition};
use mpsc_mcp::tree::{CrawlBudget, ChildItem, ErrorPolicy};

// ------------------------------------------------------- test generators

/// A manual state-machine generator (spec §6.3): yields a fixed list, one
/// child at a time. Satisfies `Generator` (Iterator + Send).
struct VecGen {
    items: std::vec::IntoIter<ChildItem>,
}
impl Iterator for VecGen {
    type Item = ChildItem;
    fn next(&mut self) -> Option<ChildItem> {
        self.items.next()
    }
}
fn mkgen(items: Vec<ChildItem>) -> VecGen {
    VecGen {
        items: items.into_iter(),
    }
}
fn child(url: &str) -> ChildItem {
    ChildItem::url(url)
}

fn sorted_urls(items: &[mpsc_mcp::pipeline::JobResult]) -> Vec<String> {
    let mut v: Vec<String> = items.iter().map(|i| i.url.clone()).collect();
    v.sort();
    v
}

// ----------------------------------------------------------- spawn_crawl

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spawn_crawl_drains_generator_children() {
    let p = make_pipe(FaultyFetcher::new(), 2, 8, None, None);
    let drain = p.spawn_crawl(
        mkgen(vec![
            child("http://x/a"),
            child("http://x/b"),
            child("http://x/c"),
        ]),
        CrawlBudget::new(),
        ErrorPolicy::Continue,
        0,
    )
    .await;
    // Await the drain handle: the generator has finished pushing, so
    // `drain_all` can't mistake a transient empty queue (between yields)
    // for exhaustion.
    drain.await.unwrap();
    let items = drain_all(&p, Duration::from_secs(10)).await;
    assert_eq!(sorted_urls(&items), vec!["http://x/a", "http://x/b", "http://x/c"]);
}

// -------------------------------------------------------------- seen-set

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crawl_seen_set_dedupes_url_and_doi() {
    let p = make_pipe(FaultyFetcher::new(), 2, 8, None, None);
    let drain = p.spawn_crawl(
        mkgen(vec![
            child("http://x/a").doi("10.1/abc"),
            child("http://x/b").doi("10.1/def"),
            // Same DOI as /a (different URL) → duplicate, skipped.
            ChildItem::url("http://x/a-mirror").doi("10.1/abc"),
            // Same URL as /a → duplicate, skipped.
            child("http://x/a"),
        ]),
        CrawlBudget::new(),
        ErrorPolicy::Continue,
        0,
    )
    .await;
    // Await the drain handle: the generator has finished pushing, so
    // `drain_all` can't mistake a transient empty queue (between yields)
    // for exhaustion.
    drain.await.unwrap();
    let items = drain_all(&p, Duration::from_secs(10)).await;
    assert_eq!(
        sorted_urls(&items),
        vec!["http://x/a", "http://x/b"],
        "DOI dup and URL dup both skipped"
    );
}

// ---------------------------------------------------------------- budget

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn budget_max_children_bounds_the_crawl() {
    let p = make_pipe(FaultyFetcher::new(), 2, 8, None, None);
    let drain = p.spawn_crawl(
        mkgen(vec![
            child("http://x/1"),
            child("http://x/2"),
            child("http://x/3"),
            child("http://x/4"),
            child("http://x/5"),
        ]),
        CrawlBudget {
            max_depth: None,
            max_children: Some(3),
        },
        ErrorPolicy::Continue,
        0,
    )
    .await;
    // Await the drain handle: the generator has finished pushing, so
    // `drain_all` can't mistake a transient empty queue (between yields)
    // for exhaustion.
    drain.await.unwrap();
    let items = drain_all(&p, Duration::from_secs(10)).await;
    assert_eq!(items.len(), 3, "budget capped the crawl at 3");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn budget_max_depth_skips_deeper_children() {
    let p = make_pipe(FaultyFetcher::new(), 2, 8, None, None);
    let drain = p.spawn_crawl(
        mkgen(vec![
            child("http://x/d0").depth(0),
            child("http://x/d1").depth(1),
            child("http://x/d2").depth(2),
        ]),
        CrawlBudget {
            max_depth: Some(1),
            max_children: None,
        },
        ErrorPolicy::Continue,
        0,
    )
    .await;
    // Await the drain handle: the generator has finished pushing, so
    // `drain_all` can't mistake a transient empty queue (between yields)
    // for exhaustion.
    drain.await.unwrap();
    let items = drain_all(&p, Duration::from_secs(10)).await;
    assert_eq!(
        sorted_urls(&items),
        vec!["http://x/d0", "http://x/d1"],
        "the depth-2 child was beyond the cap"
    );
}

// ---------------------------------------------------------- error policy

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fail_fast_stops_the_generation() {
    // One worker, sequential: /err fails first → fail_fast drops the backlog,
    // so the two slow jobs behind it never run.
    let f = FaultyFetcher::new().with("http://x/slow", 50);
    let p = make_pipe(f, 1, 8, None, None);
    p.configure_crawl(CrawlBudget::new(), ErrorPolicy::FailFast, 0, false)
        .await;
    p.enqueue(
        vec![
            "http://x/err".into(),
            "http://x/slow".into(),
            "http://x/slow2".into(),
        ],
        None,
    )
    .await;
    let items = drain_all(&p, Duration::from_secs(10)).await;
    assert_eq!(items.len(), 1, "fail_fast stopped the generation after the error");
    assert_eq!(items[0].status, JobStatus::Error);
    assert!(items[0].error.is_some(), "the error carrier rode the item");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tripwire_pauses_at_threshold() {
    // One worker, threshold 2: err/a (1), err/b (2 → pause), then the worker
    // parks at the pause check; err/c and /ok never get claimed.
    let p = make_pipe(FaultyFetcher::new(), 1, 8, None, None);
    p.configure_crawl(CrawlBudget::new(), ErrorPolicy::Tripwire, 2, false)
        .await;
    p.enqueue(
        vec![
            "http://x/err/a".into(),
            "http://x/err/b".into(),
            "http://x/err/c".into(),
            "http://x/ok".into(),
        ],
        None,
    )
    .await;
    assert!(
        wait_until(Duration::from_secs(10), || p.is_paused()).await,
        "tripwire should have paused"
    );
    assert_eq!(p.counters().errors.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn error_item_carries_task_error() {
    let p = make_pipe(FaultyFetcher::new(), 1, 8, None, None);
    p.enqueue(vec!["http://x/err".into()], None).await;
    let items = drain_all(&p, Duration::from_secs(10)).await;
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].status, JobStatus::Error);
    let err = items[0].error.as_ref().expect("error carrier present");
    assert!(
        err.error_message.contains("url-convention error"),
        "carrier message: {}",
        err.error_message
    );
}

// --------------------------------------------------------- pause / resume

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pause_resume_suspends_and_continues() {
    let f = FaultyFetcher::new()
        .with("http://x/a", 300)
        .with("http://x/b", 300);
    let p = make_pipe(f, 2, 8, None, None);
    // Pause *before* enqueue: the workers spawn but park at the pause check,
    // so nothing is claimed while paused.
    p.pause();
    p.enqueue(vec!["http://x/a".into(), "http://x/b".into()], None)
        .await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    let rep = p.poll(10, 200).await;
    assert_eq!(rep.drained, 0, "paused before claim: nothing drains");
    assert!(p.is_paused());
    // Resume → the parked workers wake and the jobs flow.
    p.resume();
    let items = drain_all(&p, Duration::from_secs(10)).await;
    assert_eq!(items.len(), 2, "resume continues the generation");
}

// ------------------------------------------------------------ poll_until

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn poll_until_errors_wakes_on_threshold() {
    let p = make_pipe(FaultyFetcher::new(), 2, 8, None, None);
    p.enqueue(
        vec![
            "http://x/err/a".into(),
            "http://x/err/b".into(),
            "http://x/ok".into(),
        ],
        None,
    )
    .await;
    let rep = p
        .poll_until(PollCondition::ErrorsAtLeast(2), 10, 5000)
        .await;
    assert!(p.counters().errors.load(Ordering::SeqCst) >= 2);
    assert!(rep.drained >= 1, "the wake carried at least one item");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn poll_until_drained_wakes_when_exhausted() {
    let p = make_pipe(FaultyFetcher::new().with("http://x/a", 50), 1, 8, None, None);
    p.enqueue(vec!["http://x/a".into()], None).await;
    let rep = p
        .poll_until(PollCondition::Drained, 10, 5000)
        .await;
    assert_eq!(rep.remaining_in_flight, 0, "queue exhausted");
}

// --------------------------------------------------- orchestrator dedupe

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn orchestrator_enqueue_dedupe_skips_repeats() {
    let p = make_pipe(FaultyFetcher::new(), 2, 8, None, None);
    p.configure_crawl(CrawlBudget::new(), ErrorPolicy::Continue, 0, true)
        .await;
    let rep = p
        .enqueue(
            vec!["http://x/a".into(), "http://x/b".into(), "http://x/a".into()],
            None,
        )
        .await;
    assert_eq!(rep.queued, 2, "the repeated /a was deduped by the seen-set");
}

// ------------------------------------------------------- MCP end-to-end

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mcp_surfaces_the_tree_tools() {
    let db = std::env::temp_dir().join(format!("tree-mcp-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&db);
    let mut d = McpDriver::spawn(&db, &[]).await;

    // tools/list advertises the new tools.
    let list = d.call("tools/list", serde_json::json!({})).await;
    let names: Vec<String> = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str().map(String::from))
        .collect();
    for want in ["pause_queue", "resume_queue", "poll_until"] {
        assert!(names.contains(&want.to_string()), "tool {want} advertised");
    }

    // enqueue arms the crawl: dedupe collapses the repeated URL (port 1
    // refuses connection → the single job publishes an error).
    let rep = d
        .tool(
            "enqueue_downloads",
            serde_json::json!({
                "urls": ["http://127.0.0.1:1/a", "http://127.0.0.1:1/a"],
                "dedupe": true,
                "max_children": 5,
            }),
        )
        .await;
    assert_eq!(rep["queued"].as_u64(), Some(1), "dedupe via MCP");

    // pause / resume round-trip.
    let paused = d
        .tool("pause_queue", serde_json::json!({ "reason": "thinking" }))
        .await;
    assert_eq!(paused["paused"].as_bool(), Some(true));
    let resumed = d.tool("resume_queue", serde_json::json!({})).await;
    assert_eq!(resumed["paused"].as_bool(), Some(false));

    // poll_until on the error condition (the refused fetch published one).
    let until = d
        .tool(
            "poll_until",
            serde_json::json!({ "when": "errors", "errors_at_least": 1, "wait_ms": 8000 }),
        )
        .await;
    assert!(
        until["drained"].as_u64().unwrap_or(0) >= 1,
        "poll_until carried the errored item: {until}"
    );

    d.shutdown().await;
    let _ = std::fs::remove_file(&db);
}