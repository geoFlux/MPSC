//! Tests-are-the-spec — SQLite's philosophy layer: the suite is the
//! behavioral documentation, and "whenever a bug is reported, that bug is
//! not considered fixed until new test cases that would exhibit the bug
//! have been added."
//!
//! Pinned here: the contracts AGENTS.md and the tool schemas state —
//! poll/cancel report fields, the exhaustion invariant, get_payload
//! retrieval (the spec-01 gap both builds answered differently), the store
//! status mapping, and the stdio protocol surface (version echo/fallback,
//! −32700, −32601, notifications, tool errors, stdout hygiene) — plus the
//! dual-era wire: `server/discover`, the −32022 version gate, the
//! `resultType` sweep, request-scope cancel, and the SEP-2577 logLevel
//! gate.

mod common;

use std::path::PathBuf;
use std::time::Duration;

use common::{drain_all, make_pipe, temp_store, wait_until, FaultyFetcher, McpDriver, MockHttp};
use mpsc_mcp::pipeline::JobStatus;
use mpsc_mcp::store::StoredPayload;
use serde_json::{json, Value};

fn urls(n: usize, prefix: &str) -> Vec<String> {
    (0..n).map(|i| format!("{prefix}{i}")).collect()
}

fn spec_db(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!("mpsc-mcp-spec-{tag}-{}.db", std::process::id()))
}

fn cleanup_db(path: &PathBuf) {
    for suffix in ["", "-wal", "-shm"] {
        let mut p = path.as_os_str().to_os_string();
        p.push(suffix);
        let _ = std::fs::remove_file(PathBuf::from(&p));
    }
}

// ------------------------------------------------- report field contracts

/// PollReport field semantics, as AGENTS.md states them: `remaining_in_flight
/// = queued + running`; `buffered_in_ring` decrements on drain;
/// `completed_total` is lifetime.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn poll_report_field_contract() {
    let f = FaultyFetcher::new().with("b", 500).with("c", 500);
    let p = make_pipe(f, 1, 8, None, None);
    p.enqueue(vec!["a".into(), "b".into(), "c".into()], None).await;
    // "a" (no delay) completes into the ring; "b" is mid-fetch; "c" waits.
    assert!(
        wait_until(Duration::from_secs(10), || {
            p.counters().buffered.load(std::sync::atomic::Ordering::SeqCst) == 1
        })
        .await
    );
    let rep = p.poll(10, 0).await;
    assert_eq!(rep.drained, 1);
    assert_eq!(rep.items.len(), 1);
    assert_eq!(rep.buffered_in_ring, 0, "drain decrements buffered");
    assert_eq!(rep.completed_total, 1);
    let c = p.counters();
    assert_eq!(
        rep.remaining_in_flight,
        c.queued.load(std::sync::atomic::Ordering::SeqCst)
            + c.running.load(std::sync::atomic::Ordering::SeqCst),
        "remaining = queued + running"
    );
    assert_eq!(rep.queued_in_backlog, c.queued.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(rep.running, c.running.load(std::sync::atomic::Ordering::SeqCst));
    // Item shape (AGENTS.md: {job_id, url, status, http_status, bytes, elapsed_ms, digest}).
    let it = &rep.items[0];
    assert_eq!(it.url, "a");
    assert_eq!(it.status, JobStatus::Ok);
    assert!(it.http_status.is_some() && it.bytes.is_some());
    assert!(it.digest.contains("BODY of"), "digest: {}", it.digest);
}

/// CancelReport accounting, exact: K=1 with s1 done (ring 1), s2 mid-fetch
/// (400 ms), s3–s5 queued. Every job lands in exactly one report bucket.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_report_accounting() {
    let f = FaultyFetcher::new().with("s2", 400);
    let p = make_pipe(f, 1, 8, None, None);
    p.enqueue(
        vec!["s1".into(), "s2".into(), "s3".into(), "s4".into(), "s5".into()],
        None,
    )
    .await;
    assert!(
        wait_until(Duration::from_secs(10), || {
            let c = p.counters();
            use std::sync::atomic::Ordering;
            c.buffered.load(Ordering::SeqCst) == 1
                && c.running.load(Ordering::SeqCst) == 1
                && c.queued.load(Ordering::SeqCst) == 3
        })
        .await,
        "1 buffered + 1 running + 3 queued before cancel"
    );
    let rep = p.cancel(Some("accounting".into())).await;
    assert_eq!(rep.flushed_from_ring, 1, "the unread slot flushes");
    assert_eq!(rep.backlog_dropped, 3);
    assert_eq!(rep.cancelled_in_flight, 4, "1 running + 3 queued");
    assert_eq!(rep.completed_total, 1, "s1 counted at publish");
    assert_eq!(rep.reason.as_deref(), Some("accounting"));
}

/// AGENTS.md exhaustion contract: `remaining_in_flight == 0 &&
/// buffered_in_ring == 0` → the queue is done; stop polling.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exhaustion_invariant() {
    let p = make_pipe(FaultyFetcher::new(), 2, 8, None, None);
    p.enqueue(urls(5, "job"), None).await;
    let items = drain_all(&p, Duration::from_secs(20)).await;
    assert_eq!(items.len(), 5);
    let rep = p.poll(10, 120).await;
    assert_eq!(rep.drained, 0);
    assert_eq!(rep.remaining_in_flight, 0);
    assert_eq!(rep.buffered_in_ring, 0);
    assert_eq!(rep.completed_total, 5);
}

// ------------------------------------------------- offload retrieval

/// get_payload's store path, pinned directly: the spec-01 gap (offload
/// with no specified retrieval tool) answered with a round-trip.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn get_payload_roundtrip() {
    let store = temp_store("payload-roundtrip");
    store
        .put(StoredPayload {
            job_id: 7,
            url: "http://x/a".into(),
            status: "ok",
            http_status: Some(200),
            bytes: 42,
            fetched_at_ms: 123,
            elapsed_ms: 45,
            task_prompt: Some("find x".into()),
            text: "FULL-TEXT body".into(),
            queue_id: Some("gen-q".into()),
        })
        .await
        .unwrap();
    let got = store.get(7).await.unwrap().expect("stored");
    assert_eq!(got.url, "http://x/a");
    assert_eq!(got.queue_id.as_deref(), Some("gen-q"), "queue_id round-trips");
    assert_eq!(got.status, "ok");
    assert_eq!(got.http_status, Some(200));
    assert_eq!(got.bytes, 42);
    assert_eq!(got.fetched_at_ms, 123);
    assert_eq!(got.task_prompt.as_deref(), Some("find x"));
    assert_eq!(got.text, "FULL-TEXT body");
    assert!(store.get(999).await.unwrap().is_none(), "missing job → None");
}

/// Store status mapping round-trips for all three statuses, and a re-put
/// of the same job_id replaces (INSERT OR REPLACE contract).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_status_mapping() {
    let store = temp_store("status-map");
    for (i, st) in ["ok", "http", "error"].iter().enumerate() {
        store
            .put(StoredPayload {
                job_id: i as i64,
                url: "u".into(),
                status: st,
                http_status: None,
                bytes: 0,
                fetched_at_ms: 0,
                elapsed_ms: 0,
                task_prompt: None,
                text: "t".into(),
                queue_id: None,
            })
            .await
            .unwrap();
    }
    for (i, st) in ["ok", "http", "error"].iter().enumerate() {
        let got = store.get(i as i64).await.unwrap().unwrap();
        assert_eq!(got.status, *st, "status {st} round-trips");
    }
    store
        .put(StoredPayload {
            job_id: 0,
            url: "u2".into(),
            status: "http",
            http_status: Some(404),
            bytes: 5,
            fetched_at_ms: 0,
            elapsed_ms: 0,
            task_prompt: None,
            text: "replaced".into(),
            queue_id: None,
        })
        .await
        .unwrap();
    let got = store.get(0).await.unwrap().unwrap();
    assert_eq!(got.text, "replaced", "INSERT OR REPLACE");
    assert_eq!(got.status, "http");
}

// ------------------------------------------------- stdio protocol surface

/// Malformed JSON → −32700 (id null); unknown method → −32601; ping → {};
/// notifications are silent (the next id echo proves no stray frame).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn protocol_malformed_and_unknown() {
    let db = spec_db("malformed");
    let mut d = McpDriver::spawn(&db, &[]).await;

    let resp = d.raw("{not json at all").await;
    assert_eq!(resp["error"]["code"], -32700, "parse error: {resp}");
    assert!(resp["id"].is_null(), "parse error carries id null");

    let resp = d.call("bogus/method", json!({})).await;
    assert_eq!(resp["error"]["code"], -32601, "method not found: {resp}");

    let resp = d.call("ping", json!({})).await;
    assert_eq!(
        resp["result"]["resultType"], "complete",
        "ping → resultType envelope: {resp}"
    );

    d.notify("notifications/initialized", json!({})).await;
    let resp = d.call("ping", json!({})).await;
    assert_eq!(
        resp["result"]["resultType"], "complete",
        "notification answered nothing"
    );

    d.shutdown().await;
    cleanup_db(&db);
}

/// initialize: version echoed when supplied, 2024-11-05 fallback when not
/// (Strata's convention; the lifecycle spec lets a server answer with a
/// version it supports).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn protocol_version_fallback() {
    let db = spec_db("version");
    let mut d = McpDriver::spawn(&db, &[]).await;

    let init = d
        .call(
            "initialize",
            json!({ "capabilities": {}, "clientInfo": { "name": "t", "version": "0" } }),
        )
        .await;
    assert_eq!(init["result"]["protocolVersion"], "2024-11-05", "fallback");

    let init2 = d
        .call(
            "initialize",
            json!({ "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": { "name": "t", "version": "0" } }),
        )
        .await;
    assert_eq!(init2["result"]["protocolVersion"], "2025-06-18", "echo");

    d.shutdown().await;
    cleanup_db(&db);
}

/// Every tool-error path: empty/missing/non-array urls, get_payload
/// without job_id, unknown job_id, unknown tool.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tool_error_contract() {
    let db = spec_db("tool-errors");
    let mut d = McpDriver::spawn(&db, &[]).await;

    let (is_err, text) = d.tool_full("enqueue_downloads", json!({})).await;
    assert!(is_err, "missing urls → isError");
    assert!(text.contains("urls"), "{text}");

    let (is_err, _) = d
        .tool_full("enqueue_downloads", json!({ "urls": [] }))
        .await;
    assert!(is_err, "empty urls → isError");

    let (is_err, _) = d
        .tool_full("enqueue_downloads", json!({ "urls": "nope" }))
        .await;
    assert!(is_err, "non-array urls → isError");

    let (is_err, text) = d.tool_full("get_payload", json!({})).await;
    assert!(is_err, "get_payload without job_id → isError");
    assert!(text.contains("job_id"), "{text}");

    let (is_err, text) = d
        .tool_full("get_payload", json!({ "job_id": 999_999 }))
        .await;
    assert!(is_err, "unknown job_id → isError");
    assert!(text.contains("no payload"), "{text}");

    let (is_err, text) = d.tool_full("bogus_tool", json!({})).await;
    assert!(is_err, "unknown tool → isError");
    assert!(text.contains("unknown tool"), "{text}");

    d.shutdown().await;
    cleanup_db(&db);
}

/// get_payload max_chars: truncation flag + total_chars accounting, both
/// sides of the boundary.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn get_payload_max_chars_truncation() {
    let mock = MockHttp::start().await;
    let db = spec_db("max-chars");
    let mut d = McpDriver::spawn(&db, &[]).await;

    d.tool("enqueue_downloads", json!({ "urls": [mock.url("/ok")] }))
        .await;
    let mut job_id = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while job_id.is_none() && tokio::time::Instant::now() < deadline {
        let poll = d.tool("poll_completed", json!({ "max_items": 5, "wait_ms": 500 })).await;
        let items = poll["items"].as_array().cloned().unwrap_or_default();
        if let Some(first) = items.first() {
            job_id = first["job_id"].as_i64();
        }
    }
    let job_id = job_id.expect("job completed");

    let clipped = d
        .tool("get_payload", json!({ "job_id": job_id, "max_chars": 10 }))
        .await;
    assert_eq!(clipped["truncated"], true, "10 of 23 chars → truncated");
    assert_eq!(
        clipped["text"].as_str().unwrap().chars().count(),
        10,
        "clipped to max_chars"
    );
    assert_eq!(clipped["total_chars"], 23, "MOCK-OK-BODY alpha beta");

    let full = d.tool("get_payload", json!({ "job_id": job_id })).await;
    assert_eq!(full["truncated"], false);
    assert_eq!(full["text"], "MOCK-OK-BODY alpha beta");

    d.shutdown().await;
    cleanup_db(&db);
}

/// `workers` parameter over stdio: the report reflects the effective pool
/// size (overriding the driver's BP_WORKERS=4), and the queue drains.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn enqueue_workers_param_over_mcp() {
    let mock = MockHttp::start().await;
    let db = spec_db("workers-param");
    let mut d = McpDriver::spawn(&db, &[]).await;

    let rep = d
        .tool("enqueue_downloads", json!({
            "urls": [mock.url("/ok"), mock.url("/plain")],
            "workers": 2,
        }))
        .await;
    assert_eq!(rep["workers"], 2, "effective pool size in report: {rep}");
    assert_eq!(rep["queued"], 2);

    // A poll returns at the *first* item and takes whatever else is
    // buffered — the second job may still be in flight, so poll in a
    // loop (AGENTS.md: trickle arrival in small batches is normal).
    let mut drained = 0;
    for _ in 0..10 {
        let poll = d
            .tool("poll_completed", json!({ "max_items": 5, "wait_ms": 2000 }))
            .await;
        drained += poll["drained"].as_u64().unwrap_or(0);
        if drained == 2 {
            break;
        }
    }
    assert_eq!(drained, 2, "both jobs drained");

    d.shutdown().await;
    cleanup_db(&db);
}

/// stdout hygiene (spec 01, Constraint 1): protocol frames only on stdout,
/// logs on stderr, and every frame is exactly one line — the tool text is
/// pretty-printed (its newlines are JSON-escaped inside the string, never
/// raw on the wire).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stdout_hygiene() {
    let mock = MockHttp::start().await;
    let db = spec_db("hygiene");
    let mut d = McpDriver::spawn(&db, &[]).await;

    d.tool("enqueue_downloads", json!({ "urls": [mock.url("/ok")] }))
        .await;
    let poll = d.tool("poll_completed", json!({ "max_items": 5, "wait_ms": 1500 })).await;
    assert_eq!(poll["drained"], 1, "{poll}");

    // Logs went to stderr, not stdout.
    let logs = d.stderr_lines();
    assert!(
        logs.iter().any(|l| l.contains("tools/call enqueue_downloads")),
        "stderr carries the call log: {logs:?}"
    );
    assert!(
        logs.iter().any(|l| l.contains("mpsc-mcp") && l.contains("ready")),
        "startup banner on stderr"
    );

    // The wire frame was one line (read_line + parse succeeded inside
    // `tool`), and the parsed text is pretty-printed — raw newlines exist
    // inside the JSON string, escaped on the wire.
    let text = poll["items"][0]["digest"].as_str().unwrap();
    let _ = text;
    let payload_text = d
        .tool("poll_completed", json!({ "max_items": 5, "wait_ms": 100 }))
        .await["drained"]
        .clone();
    assert_eq!(payload_text, 0, "second poll empty");
    // Pretty-print proof: fetch a payload and inspect the raw frame shape.
    let raw = d
        .raw(&serde_json::to_string(&json!({
            "jsonrpc": "2.0", "id": 999, "method": "tools/call",
            "params": { "name": "poll_completed", "arguments": { "max_items": 5, "wait_ms": 50 } }
        })).unwrap())
        .await;
    let body_text = raw["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        body_text.contains('\n'),
        "tool text is pretty-printed (escaped newlines in the string): {body_text:?}"
    );

    d.shutdown().await;
    cleanup_db(&db);
}

// --------------------------------------------------- dual-era wire (2026)

/// `server/discover`: the 2026-leg cold-start probe — supported versions
/// (modern head first), capabilities (tools + the tasks extension),
/// serverInfo, and the DiscoverResult cache fields.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_discover_shape() {
    let db = spec_db("discover");
    let mut d = McpDriver::spawn(&db, &[]).await;

    let resp = d.call("server/discover", json!({})).await;
    let r = &resp["result"];
    assert_eq!(r["resultType"], "complete", "{resp}");
    let versions = r["supportedVersions"].as_array().unwrap().clone();
    assert_eq!(versions[0], "2026-07-28", "modern head: {versions:?}");
    assert!(versions.contains(&json!("2024-11-05")), "wire floor: {versions:?}");
    assert_eq!(r["ttlMs"], 0);
    assert_eq!(r["cacheScope"], "private");
    assert_eq!(r["serverInfo"]["name"], "mpsc-backpressure");
    assert!(r["capabilities"]["tools"].is_object());
    assert!(
        r["capabilities"]["extensions"]["io.modelcontextprotocol/tasks"].is_object(),
        "tasks advertised via extensions: {r}"
    );

    d.shutdown().await;
    cleanup_db(&db);
}

/// −32022: a request-scope `_meta…/protocolVersion` the server does not
/// support → `Unsupported protocol version` with `data.{supported,
/// requested}`. A supported version passes the gate; an unknown top-level
/// `protocolVersion` on initialize still negotiates down (no error).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unsupported_meta_version() {
    let db = spec_db("meta-version");
    let mut d = McpDriver::spawn(&db, &[]).await;

    let resp = d
        .call(
            "ping",
            json!({
                "_meta": { "io.modelcontextprotocol/protocolVersion": "1999-01-01" }
            }),
        )
        .await;
    assert_eq!(resp["error"]["code"], -32022, "{resp}");
    assert_eq!(resp["error"]["message"], "Unsupported protocol version");
    let supported = resp["error"]["data"]["supported"].as_array().unwrap().clone();
    assert!(supported.contains(&json!("2026-07-28")), "{supported:?}");
    assert_eq!(resp["error"]["data"]["requested"], "1999-01-01");

    // A supported version passes the gate.
    let resp = d
        .call(
            "ping",
            json!({
                "_meta": { "io.modelcontextprotocol/protocolVersion": "2026-07-28" }
            }),
        )
        .await;
    assert_eq!(resp["result"]["resultType"], "complete", "{resp}");

    // initialize negotiates rather than erroring: unknown top-level
    // protocolVersion → the wire floor.
    let init = d
        .call(
            "initialize",
            json!({
                "protocolVersion": "1999-01-01",
                "capabilities": {},
                "clientInfo": { "name": "t", "version": "0" }
            }),
        )
        .await;
    assert_eq!(init["result"]["protocolVersion"], "2024-11-05", "fallback");

    d.shutdown().await;
    cleanup_db(&db);
}

/// resultType sweep: initialize, tools/list, and ping all carry the 2026
/// envelope discriminator; tools/list also carries ttlMs/cacheScope on
/// both legs; 2026-07-28 echoes through initialize.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn result_type_sweep() {
    let db = spec_db("resulttype");
    let mut d = McpDriver::spawn(&db, &[]).await;

    let init = d
        .call(
            "initialize",
            json!({
                "protocolVersion": "2026-07-28",
                "capabilities": {},
                "clientInfo": { "name": "t", "version": "0" }
            }),
        )
        .await;
    assert_eq!(init["result"]["protocolVersion"], "2026-07-28", "2026 echoes");
    assert_eq!(init["result"]["resultType"], "complete");

    let list = d.call("tools/list", json!({})).await;
    assert_eq!(list["result"]["resultType"], "complete");
    assert_eq!(list["result"]["ttlMs"], 0);
    assert_eq!(list["result"]["cacheScope"], "private");

    let ping = d.call("ping", json!({})).await;
    assert_eq!(ping["result"]["resultType"], "complete");

    d.shutdown().await;
    cleanup_db(&db);
}

/// §4.5 request-scope cancel: an id-less `notifications/cancelled` for a
/// waiting poll's id short-circuits the wait — the poll answers
/// `cancelled: true` instead of blocking to its timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_notification_aborts_poll() {
    let mock = MockHttp::start().await;
    let db = spec_db("req-cancel");
    let mut d = McpDriver::spawn(&db, &[]).await;
    d.notify("notifications/initialized", json!({})).await;

    // One slow job, so the poll is genuinely waiting.
    d.tool("enqueue_downloads", json!({ "urls": [mock.url("/slow/5000")] }))
        .await;

    // Fire the poll without reading, then cancel its request id. The
    // reader task fast-paths the id-less notification the moment it reads
    // it — the waiting poll wakes on the notify.
    let poll_id = d
        .send_request(
            "tools/call",
            json!({
                "name": "poll_completed",
                "arguments": { "max_items": 5, "wait_ms": 8000 }
            }),
        )
        .await;
    d.send_raw(
        &serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": { "requestId": poll_id, "reason": "test" }
        }))
        .unwrap(),
    )
    .await;

    let resp = d.read_response().await;
    assert_eq!(resp["id"].as_i64(), Some(poll_id), "id echo: {resp}");
    let text = resp["result"]["content"][0]["text"].as_str().unwrap();
    let rep: Value = serde_json::from_str(text).unwrap();
    assert_eq!(rep["cancelled"], true, "fast-path cancelled report: {rep}");

    d.shutdown().await;
    cleanup_db(&db);
}

/// §4.6 logLevel gate (SEP-2577): heartbeat frames ride stdout while the
/// client is on the legacy leg; a modern leg without `logLevel` goes
/// silent; `logLevel` re-opens the gate. The poll-field heartbeats ride
/// regardless of the gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn log_level_gate() {
    let mock = MockHttp::start().await;
    let db = spec_db("loglevel");
    let mut d = McpDriver::spawn(&db, &[]).await;

    // Legacy leg: initialize with no _meta version at all.
    d.call(
        "initialize",
        json!({
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": { "name": "t", "version": "0" }
        }),
    )
    .await;
    d.tool("enqueue_downloads", json!({ "urls": [mock.url("/slow/400")] }))
        .await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    let poll = d
        .tool("poll_completed", json!({ "max_items": 1, "wait_ms": 100 }))
        .await;
    let frames = d.drain_notifications();
    assert!(
        frames.iter().any(|f| f["method"] == "notifications/message"),
        "legacy leg emits heartbeat frames: {frames:?}"
    );
    assert!(
        !poll["heartbeats"].as_array().unwrap().is_empty(),
        "poll-field heartbeats ride regardless: {poll}"
    );

    // Modern leg, no logLevel: gate closed — the frames go silent.
    d.call(
        "ping",
        json!({
            "_meta": { "io.modelcontextprotocol/protocolVersion": "2026-07-28" }
        }),
    )
    .await;
    d.tool("enqueue_downloads", json!({ "urls": [mock.url("/slow/400")] }))
        .await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    let poll = d
        .tool("poll_completed", json!({ "max_items": 1, "wait_ms": 100 }))
        .await;
    let frames = d.drain_notifications();
    assert!(
        frames.iter().all(|f| f["method"] != "notifications/message"),
        "modern leg without logLevel is silent: {frames:?}"
    );
    assert!(
        !poll["heartbeats"].as_array().unwrap().is_empty(),
        "the gate does not touch the poll field: {poll}"
    );

    // Modern + logLevel: gate re-opens.
    d.call(
        "ping",
        json!({
            "_meta": {
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/logLevel": "info"
            }
        }),
    )
    .await;
    d.tool("enqueue_downloads", json!({ "urls": [mock.url("/slow/400")] }))
        .await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    d.tool("poll_completed", json!({ "max_items": 1, "wait_ms": 100 }))
        .await;
    let frames = d.drain_notifications();
    assert!(
        frames.iter().any(|f| f["method"] == "notifications/message"),
        "logLevel re-opens the gate: {frames:?}"
    );

    d.shutdown().await;
    cleanup_db(&db);
}