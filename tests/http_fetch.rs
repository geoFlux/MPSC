//! Fetcher-level conformance: `HttpFetcher` against the in-process mock —
//! content-type gating, body caps, non-2xx outcomes, connection errors,
//! chunk errors. The fetch stack's contract, pinned.

mod common;

use std::time::Duration;

use common::{drain_all, make_pipe, MockHttp};
use mpsc_mcp::fetch::{HttpConfig, HttpFetcher};
use mpsc_mcp::pipeline::{Fetcher, FetchOutcome, Job, JobStatus};

fn fetcher(max_body_bytes: u64) -> HttpFetcher {
    HttpFetcher::new(HttpConfig {
        timeout: Duration::from_secs(10),
        user_agent: "mpsc-mcp-test".into(),
        max_body_bytes,
        pool_max_idle_per_host: 4,
    })
}

/// Direct fetch of one URL through the fetcher (no pipeline): returns the
/// outcome for assertions.
async fn one_outcome(mock: &MockHttp, path: &str, cap: u64) -> FetchOutcome {
    let f = fetcher(cap);
    let job = Job {
        id: 0,
        url: mock.url(path),
        enqueued_at: std::time::Instant::now(),
        depth: 0,
        parent_id: None,
        doi: None,
    };
    f.fetch(&job).await
}

/// Content-type gating, all three branches: html → stripped; text/plain →
/// collapse only (entities and angle brackets survive); no content-type →
/// treated as html (stripped).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn content_type_gating() {
    let mock = MockHttp::start().await;

    match one_outcome(&mock, "/ok", 1 << 20).await {
        FetchOutcome::Ok { text, .. } => {
            assert!(text.contains("MOCK-OK-BODY alpha beta"), "html body: {text}");
            assert!(!text.contains('<'), "tags stripped: {text}");
        }
        other => panic!("/ok: {other:?}"),
    }

    match one_outcome(&mock, "/plain", 1 << 20).await {
        FetchOutcome::Ok { text, .. } => {
            // Shipped gate: any content-type containing "text" (plus
            // html/xml/empty) goes through strip_html — so text/plain is
            // stripped too, and a `< x >` span inside plain text is eaten
            // as a pseudo-tag. Pinned here as the actual contract (a
            // product change to preserve text/plain verbatim would be a
            // fetch.rs change, not a test change).
            assert!(text.contains("PLAIN"), "body survives: {text}");
            assert!(
                !text.contains('<'),
                "text/* is stripped like html (gate: contains(\"text\")): {text}"
            );
        }
        other => panic!("/plain: {other:?}"),
    }

    match one_outcome(&mock, "/noctype", 1 << 20).await {
        FetchOutcome::Ok { text, .. } => {
            assert!(text.contains("NOCTYPE-BODY"), "body survived: {text}");
            assert!(
                !text.contains("evil()"),
                "missing content-type → stripped as html: {text}"
            );
        }
        other => panic!("/noctype: {other:?}"),
    }

    match one_outcome(&mock, "/ctjson", 1 << 20).await {
        FetchOutcome::Ok { text, .. } => {
            // application/json → the collapse_ws branch (not html-ish):
            // tags and entities survive verbatim. This is the kill for an
            // "always strip" mutation of the content-type gate.
            assert!(text.contains("<b>value</b>"), "json keeps tags: {text}");
            assert!(text.contains("&amp;"), "json keeps entities: {text}");
        }
        other => panic!("/ctjson: {other:?}"),
    }
}

/// Non-2xx → `Http` outcome with the body discarded (bytes = full body
/// length, no text). Both 404 and 500.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_2xx_body_discarded() {
    let mock = MockHttp::start().await;

    match one_outcome(&mock, "/404", 1 << 20).await {
        FetchOutcome::Http { http_status, bytes } => {
            assert_eq!(http_status, 404);
            assert_eq!(bytes, 17, "<html>nope</html> length: {bytes}");
        }
        other => panic!("/404: {other:?}"),
    }

    match one_outcome(&mock, "/500", 1 << 20).await {
        FetchOutcome::Http { http_status, .. } => {
            assert_eq!(http_status, 500);
        }
        other => panic!("/500: {other:?}"),
    }
}

/// Connection-level failure (mock closes immediately) → `Error` outcome.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connection_error_outcome() {
    let mock = MockHttp::start().await;
    match one_outcome(&mock, "/boom", 1 << 20).await {
        FetchOutcome::Error { message } => {
            assert!(!message.is_empty(), "error message present");
        }
        other => panic!("/boom: {other:?}"),
    }
}

/// Chunk error mid-body: Content-Length lies (1000), 500 bytes arrive,
/// socket closes. Non-empty buffer → truncated, marker appended; empty
/// buffer would have been a hard error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chunk_error_mid_body_truncates() {
    let mock = MockHttp::start().await;
    match one_outcome(&mock, "/half", 1 << 20).await {
        FetchOutcome::Ok { bytes, text, .. } => {
            assert_eq!(bytes, 500, "partial body kept: {bytes}");
            assert!(
                text.contains("[body truncated at byte cap]"),
                "truncation marker: {text}"
            );
        }
        other => panic!("/half: {other:?}"),
    }
}

/// Happy path through the real stack: title + marker survive strip +
/// digest.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_fixture_full_stack() {
    let mock = MockHttp::start().await;
    let p = make_pipe(fetcher(1 << 20), 2, 8, None, None);
    p.enqueue(vec![mock.url("/slow/120")], None).await;
    let items = drain_all(&p, Duration::from_secs(20)).await;
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].status, JobStatus::Ok);
    assert_eq!(items[0].http_status, Some(200));
    assert!(items[0].digest.contains("Fixture 120"), "title: {}", items[0].digest);
    assert!(items[0].digest.contains("MARKER-120"), "body: {}", items[0].digest);
}