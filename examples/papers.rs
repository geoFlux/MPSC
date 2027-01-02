//! examples/papers.rs — the citation crawl, for real.
//!
//! Origin: the bridge-spec session (2026-12-30). Jason relayed a codexAi
//! conversation about human-mediated AI bridge conversations; codexAi had
//! cited eight papers, the first being Liang et al., "Encouraging Divergent
//! Thinking in LLMs through Multi-Agent Debate" (arXiv 2305.19118). Getting
//! that paper meant walking its reference list by hand — abs page, Crossref,
//! arXiv API — one citation at a time, and the walk kept wanting to continue:
//! every cited paper has its own reference list, and so does the next one.
//!
//! This example generalizes that walk into the job surface. Given a starting
//! URL, it fetches the paper (via the Semantic Scholar Graph API — one call
//! returns metadata *and* the reference list), extracts the citations, and
//! fans out one fetch task per new citation — up to `max_depth` levels of
//! expansion, deduplicated against everything already fetched. Same shape as
//! citations.rs, but nothing is declared and nothing is mocked: the graph is
//! the real citation graph of the real paper, discovered at runtime.
//!
//!   getting paper 2305.19118                    ← the seed URL
//!   └ extracting citations                      (the reference list)
//!     └ getting citation 1 paper 2305.19118     (depth 1 — terminal at
//!       getting citation 2 paper 2305.19118      the default limit)
//!         └ ...                                 (depth 2+ when raised)
//!
//! Depth limit semantics: the seed is depth 0. A fetch task at depth `d`
//! spawns its extraction child when `d < max_depth`; the extraction's
//! children are fetches at `d + 1`. So `max_depth = 1` fetches the seed and
//! its citations but does not expand the citations' own references.
//!
//! Usage: `cargo run --release --example papers [seed_url] [max_depth]`
//! Defaults: the Liang paper, depth 1. The seed can be an arXiv URL (any
//! form), or a bare locator the Semantic Scholar API speaks: `arXiv:ID`,
//! `DOI:10.…`, `CorpusId:ID`, or `URL:https://…`.
//!
//! Rate limits: the unauthenticated Graph API is polite-1-req/s with 429s
//! under bursts — 40 per-task lookups is a 429 storm. So the fetch goes to
//! the **batch endpoint**: each extraction posts its whole wave of locators
//! (≤100 ids per chunk) in ONE request, references included, and the fetch
//! tasks consume what the batch stored. Depth 1 = two requests total (seed
//! GET + one batch); depth D ≈ one batch per extraction. A rate-limited
//! chunk is warned and its citations skipped — incidental, not systemic, so
//! one throttled burst doesn't fail-fast the whole crawl.

use std::{
    collections::{HashMap, HashSet},
    fmt::Write as _,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use mpsc_mcp::job::{JobBuilder, JobError, TaskCtx, TaskInfo, TaskStatus};
use serde_json::Value;

const S2_API: &str = "https://api.semanticscholar.org/graph/v1/paper";
const S2_FIELDS: &str = "title,year,externalIds,paperId,references.title,references.year,references.externalIds,references.paperId";
const DEFAULT_SEED: &str = "https://arxiv.org/abs/2305.19118";
const DEFAULT_DEPTH: usize = 1;

const LIMIT: usize = 4;
const STAGGER: Duration = Duration::from_millis(250);
const BATCH_CHUNK: usize = 100;
const NAME_W: usize = 38;
const BAR_WIDTH: usize = 30;

// ------------------------------------------------------------------- colors
// Same raw-ANSI palette as citations.rs: picocolors, but no dependency.

const RESET: &str = "\x1b[0m";
const BOLD: &str = "\x1b[1m";
const DIM: &str = "\x1b[2m";
const CYAN: &str = "\x1b[36m";
const GREEN: &str = "\x1b[32m";
const RED: &str = "\x1b[31m";
const MAGENTA: &str = "\x1b[35m";
const YELLOW: &str = "\x1b[33m";

fn paint(color: &str, s: &str) -> String {
    format!("{color}{s}{RESET}")
}

fn glyph(status: &TaskStatus) -> &'static str {
    match status {
        TaskStatus::Waiting => "○",
        TaskStatus::Running => "▶",
        TaskStatus::Finished => "✔",
        TaskStatus::Errored => "✖",
        TaskStatus::Canceled => "⊘",
    }
}

fn bar(done: usize, total: usize) -> String {
    let filled = if total == 0 {
        0
    } else {
        done * BAR_WIDTH / total
    };
    format!(
        "{}{}{}",
        paint(GREEN, &"█".repeat(filled)),
        paint(DIM, &"░".repeat(BAR_WIDTH - filled)),
        paint(DIM, &format!(" {done}/{total}")),
    )
}

fn fmt_time(ms: u64) -> String {
    format!("{:>5.1}s", ms as f64 / 1000.0)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn live_time(t: &TaskInfo) -> String {
    match t.status {
        TaskStatus::Running => match t.start_ms {
            Some(start) => fmt_time(now_ms().saturating_sub(start).max(0) as u64),
            None => fmt_time(t.task_time_ms),
        },
        _ => fmt_time(t.task_time_ms),
    }
}

fn truncate(s: &str, n: usize) -> String {
    if s.chars().count() <= n {
        s.to_string()
    } else {
        let cut: String = s.chars().take(n - 1).collect();
        format!("{cut}…")
    }
}

// ------------------------------------------------------------------- S2 API

/// One reference entry from a paper's reference list — just the locator;
/// the fetch task looks the rest up (title, year) when it runs.
#[derive(Clone)]
struct RefItem {
    /// A locator the S2 API accepts as a path segment.
    locator: String,
}

/// Best stable identity for a paper: arXiv id > DOI > S2 paperId.
fn locator_of(v: &Value) -> Option<String> {
    if let Some(ids) = v.get("externalIds") {
        if let Some(a) = ids.get("ArXiv").and_then(|x| x.as_str()) {
            return Some(format!("arXiv:{a}"));
        }
        if let Some(d) = ids.get("DOI").and_then(|x| x.as_str()) {
            return Some(format!("DOI:{d}"));
        }
    }
    v.get("paperId")
        .and_then(|x| x.as_str())
        .map(str::to_string)
}

/// Short display label for tree names.
fn short_label(v: &Value) -> String {
    if let Some(ids) = v.get("externalIds") {
        if let Some(a) = ids.get("ArXiv").and_then(|x| x.as_str()) {
            return a.to_string();
        }
        if let Some(d) = ids.get("DOI").and_then(|x| x.as_str()) {
            return truncate(d, 24);
        }
    }
    v.get("paperId")
        .and_then(|x| x.as_str())
        .map(|s| truncate(s, 16))
        .unwrap_or_else(|| "?".into())
}

fn ref_items(v: &Value) -> Vec<RefItem> {
    v.get("references")
        .and_then(|r| r.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|r| {
                    Some(RefItem {
                        locator: locator_of(r)?,
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Look one paper up. 404s and stubborn 429s both come back `Ok(None)` —
/// each with its own warning on the task (a paper the API doesn't know, or
/// a citation the rate limiter ate); the warning makes them distinguishable
/// in the tree. Only transport/5xx failures are real errors.
async fn s2_lookup(
    ctx: &TaskCtx,
    client: &reqwest::Client,
    locator: &str,
) -> Result<Option<Value>, JobError> {
    let url = format!("{S2_API}/{locator}?fields={S2_FIELDS}");
    for _ in 0..6 {
        let resp = client
            .get(&url)
            .send()
            .await
            .map_err(|e| JobError::new(format!("S2 lookup {locator}: {e}")))?;
        match resp.status().as_u16() {
            200 => return Ok(Some(resp.json().await.map_err(|e| JobError::new(e.to_string()))?)),
            404 => {
                ctx.warn("404 — cited but not in Semantic Scholar");
                return Ok(None);
            }
            429 => {
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
            s => {
                return Err(JobError::new(format!(
                    "S2 lookup {locator}: HTTP {s}"
                )))
            }
        }
    }
    ctx.warn("rate-limited after 6 attempts — citation skipped");
    Ok(None)
}

/// Batch-fetch a whole wave of locators in one request per chunk: the batch
/// endpoint takes up to 500 ids and returns them in order (null where a paper
/// is unknown). Results land in the shared store, keyed by locator, for the
/// fetch tasks to consume. 429s back off; a chunk that stays throttled is
/// warned and skipped — its citations will report "absent from batch".
async fn s2_batch(
    ctx: &TaskCtx,
    client: &reqwest::Client,
    locators: &[String],
    store: &Store,
) -> Result<(), JobError> {
    let url = format!("{S2_API}/batch?fields={S2_FIELDS}");
    for chunk in locators.chunks(BATCH_CHUNK) {
        let body = serde_json::json!({ "ids": chunk });
        let mut got: Option<Value> = None;
        for _ in 0..5 {
            let resp = client
                .post(&url)
                .json(&body)
                .send()
                .await
                .map_err(|e| JobError::new(format!("S2 batch: {e}")))?;
            match resp.status().as_u16() {
                200 => {
                    got = Some(resp.json().await.map_err(|e| JobError::new(e.to_string()))?);
                    break;
                }
                429 => tokio::time::sleep(Duration::from_secs(3)).await,
                s => return Err(JobError::new(format!("S2 batch: HTTP {s}"))),
            }
        }
        let Some(Value::Array(arr)) = got else {
            ctx.warn("batch rate-limited after 5 attempts — chunk skipped");
            continue;
        };
        let mut store = store.lock().unwrap();
        for (locator, item) in chunk.iter().zip(arr.iter()) {
            if !item.is_null() {
                store.insert(locator.clone(), item.clone());
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------- crawl task defs
//
// Shared crawl state: the seen-set (dedupe by locator) and the duplicate
// log. Every spawned task clones the Arcs — the crawl's SeenSet living in
// the example, exactly as in citations.rs.

type Seen = Arc<Mutex<HashSet<String>>>;
type Dups = Arc<Mutex<Vec<String>>>;
/// Batch results: locator → full paper record (with references).
type Store = Arc<Mutex<HashMap<String, Value>>>;

/// The fetch body, shared by the root task and every citation child.
async fn do_fetch(
    ctx: &TaskCtx,
    client: reqwest::Client,
    locator: String,
    depth: usize,
    max_depth: usize,
    seen: Seen,
    dups: Dups,
    store: Store,
) -> Result<(), JobError> {
    let v = if depth == 0 {
        // The seed: one GET carrying metadata and the reference list.
        ctx.status("looking up in Semantic Scholar");
        match s2_lookup(ctx, &client, &locator).await? {
            Some(v) => v,
            None => return Ok(()), // warned inside: 404 or rate-limited
        }
    } else {
        // Citation children consume what their parent's batch fetch stored.
        tokio::time::sleep(STAGGER).await; // cosmetic pacing between rows
        match store.lock().unwrap().get(&locator) {
            Some(v) => v.clone(),
            None => {
                ctx.warn("absent from batch results (rate-limited or unknown)");
                return Ok(());
            }
        }
    };

    let title = v
        .get("title")
        .and_then(|t| t.as_str())
        .unwrap_or("(untitled)");
    let year = v.get("year").and_then(|y| y.as_i64());
    ctx.status(&format!(
        "{} — {}",
        if let Some(y) = year { y.to_string() } else { "????".into() },
        truncate(title, 64),
    ));

    // Register this paper as seen (the seed arrives here too).
    {
        let mut seen = seen.lock().unwrap();
        seen.insert(locator.clone());
    }

    if depth < max_depth {
        let refs = ref_items(&v);
        spawn_extract(
            ctx,
            short_label(&v),
            refs,
            depth,
            max_depth,
            client,
            seen,
            dups,
            store,
        );
    }
    Ok(())
}

/// Fan-out node: fetch one paper, then spawn its extraction child when the
/// depth budget allows. Exists only because some extractor cited it.
fn spawn_fetch(
    ctx: &TaskCtx,
    name: &str,
    locator: String,
    depth: usize,
    max_depth: usize,
    client: reqwest::Client,
    seen: Seen,
    dups: Dups,
    store: Store,
) {
    ctx.add_task(name, move |ctx: TaskCtx| {
        let locator = locator.clone(); // Fn closure: clone what the future moves
        let (client, seen, dups, store) = (
            client.clone(),
            seen.clone(),
            dups.clone(),
            store.clone(),
        );
        async move {
            do_fetch(&ctx, client, locator, depth, max_depth, seen, dups, store).await
        }
    });
}

/// Extract one paper's citations: dedupe the reference list against the
/// seen-set (second sightings are logged, task-runner style) and fan out one
/// fetch child per new citation. `root` marks the seed's extraction: its
/// children are the top-level fan-out; deeper extractions name theirs
/// `getting citation K paper LABEL`.
fn spawn_extract(
    ctx: &TaskCtx,
    parent_label: String,
    refs: Vec<RefItem>,
    depth: usize,
    max_depth: usize,
    client: reqwest::Client,
    seen: Seen,
    dups: Dups,
    store: Store,
) {
    ctx.add_task("extracting citations", move |ctx: TaskCtx| {
        let refs = refs.clone(); // Fn closure: clone what the future moves
        let (parent_label, client, seen, dups, store) = (
            parent_label.clone(),
            client.clone(),
            seen.clone(),
            dups.clone(),
            store.clone(),
        );
        async move {
            ctx.status("reading reference list");
            tokio::time::sleep(Duration::from_millis(300)).await;

            if refs.is_empty() {
                ctx.status("no citations");
                return Ok::<(), JobError>(());
            }

            let mut fresh = Vec::new();
            {
                let mut seen = seen.lock().unwrap();
                let mut dups = dups.lock().unwrap();
                for r in &refs {
                    if seen.insert(r.locator.clone()) {
                        fresh.push(r);
                    } else {
                        dups.push(r.locator.clone());
                    }
                }
            }
            if fresh.is_empty() {
                ctx.status(&format!(
                    "0 new citations ({} already fetched)",
                    refs.len()
                ));
                return Ok(());
            }
            ctx.status(&format!("{} citations found", fresh.len()));

            // The wave's fetch: one batch request per chunk, stored for the
            // children to consume.
            let locators: Vec<String> = fresh.iter().map(|r| r.locator.clone()).collect();
            s2_batch(&ctx, &client, &locators, &store).await?;

            for (k, r) in fresh.iter().enumerate() {
                let name = format!(
                    "getting citation {} paper {parent_label}",
                    k + 1
                );
                spawn_fetch(
                    &ctx,
                    &name,
                    r.locator.clone(),
                    depth + 1,
                    max_depth,
                    client.clone(),
                    seen.clone(),
                    dups.clone(),
                    store.clone(),
                );
            }
            Ok(())
        }
    });
}

// --------------------------------------------------------------------- main

/// One rendered tree row — shared by the live frame and the final tree.
/// Depth is the task's assigned sequence minus one. Glyph: green ✔ finished,
/// yellow ⚠ finished-with-warnings, red ✖ errored, magenta ⊘ canceled,
/// yellow ▶ running, dim ○ waiting.
fn tree_row(t: &TaskInfo) -> String {
    let depth = (t.sequence as usize).saturating_sub(1);
    let indent = "  ".repeat(depth);
    let branch = if depth == 0 { "" } else { "└ " };
    let note = if !t.warnings.is_empty() {
        paint(YELLOW, &t.warnings.join("; "))
    } else if t.status == TaskStatus::Errored {
        paint(
            RED,
            t.error.as_ref().map(|e| e.message.as_str()).unwrap_or("errored"),
        )
    } else {
        paint(DIM, t.status_text.as_deref().unwrap_or(""))
    };
    let g = if t.status == TaskStatus::Finished && !t.warnings.is_empty() {
        paint(YELLOW, "⚠")
    } else {
        paint(
            if t.status == TaskStatus::Finished { GREEN }
            else if t.status == TaskStatus::Errored { RED }
            else if t.status == TaskStatus::Canceled { MAGENTA }
            else if t.status == TaskStatus::Running { YELLOW }
            else { DIM },
            glyph(&t.status),
        )
    };
    format!(
        "{indent}{branch}{g} {} {}  {}\n",
        paint(CYAN, &format!("{:<NAME_W$}", t.name)),
        live_time(t),
        note,
    )
}

#[tokio::main]
async fn main() {
    // args: [seed_url_or_locator] [max_depth]
    let mut args = std::env::args().skip(1);
    let seed = args.next().unwrap_or_else(|| DEFAULT_SEED.to_string());
    let max_depth: usize = args
        .next()
        .map(|s| s.parse().unwrap_or(DEFAULT_DEPTH))
        .unwrap_or(DEFAULT_DEPTH);

    // Seed locator: an arXiv URL becomes URL:<seed>; anything else is passed
    // through as a locator the API speaks.
    let seed_locator = if seed.starts_with("http") {
        format!("URL:{seed}")
    } else {
        seed.clone()
    };
    let seed_short = seed
        .rsplit('/')
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or(&seed)
        .to_string();

    let client = reqwest::Client::builder()
        .user_agent("mpsc-mcp/papers-example (citation crawl)")
        .build()
        .expect("reqwest client");

    let seen: Seen = Arc::new(Mutex::new(HashSet::new()));
    let dups: Dups = Arc::new(Mutex::new(Vec::new()));
    let store: Store = Arc::new(Mutex::new(HashMap::new()));

    // The whole declared graph: one root task. Everything below it is
    // discovered at runtime, from the paper's own reference list.
    let (c, s, d, st) = (client.clone(), seen.clone(), dups.clone(), store.clone());
    let root_name = format!("getting paper {seed_short}");
    let handle = JobBuilder::new()
        .limit_in_flight(LIMIT)
        .section("crawl")
        .task(&root_name, move |ctx: TaskCtx| {
            let seed_locator = seed_locator.clone(); // clone what the future moves
            let (c, s, d, st) = (c.clone(), s.clone(), d.clone(), st.clone());
            async move {
                do_fetch(&ctx, c, seed_locator, 0, max_depth, s, d, st).await
            }
        })
        .start();

    let t0 = Instant::now();
    let mut last_lines: usize = 0;

    // Live frame: the tree as it's discovered — new rows appear the moment
    // a wave claims them, so the frame *grows* with the crawl.
    loop {
        let infos = handle.infos();
        let total = infos.len();
        let done = infos
            .iter()
            .filter(|i| i.status == TaskStatus::Finished)
            .count();
        let running = infos
            .iter()
            .filter(|i| i.status == TaskStatus::Running)
            .count();

        let mut frame = String::new();
        let _ = write!(
            frame,
            "{} {}\n  {}  {}  {}  {}\n\n",
            paint(BOLD, "citation crawl"),
            paint(DIM, &format!("{seed_short} · depth {max_depth} · Semantic Scholar")),
            bar(done, total),
            paint(YELLOW, &format!("running {running}")),
            paint(DIM, &format!("queued {}", total - done - running)),
            paint(DIM, &format!("limit {LIMIT}")),
        );

        for t in &infos {
            let _ = write!(frame, "{}", tree_row(t));
        }

        // log-update: go up last_lines, clear to end of screen, print.
        if last_lines > 0 {
            print!("\x1b[{last_lines}F\x1b[J");
        }
        last_lines = frame.lines().count();
        print!("{frame}");

        if handle.finished().is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    // ------------------------------------------------------------- summary

    let result = handle.wait().await;
    print!("\x1b[{last_lines}F\x1b[J");

    let total_s = t0.elapsed().as_secs_f64();
    let infos = handle.infos();
    let total = infos.len();
    let done_count = infos.iter().filter(|i| i.status == TaskStatus::Finished).count();
    let failed_count = infos.iter().filter(|i| i.status == TaskStatus::Errored).count();
    let canceled_count = infos.iter().filter(|i| i.status == TaskStatus::Canceled).count();
    let dups = dups.lock().unwrap().clone();

    println!();
    println!(
        "{} {}",
        paint(BOLD, &paint(GREEN, "✔ crawl complete")),
        paint(DIM, &format!(" in {total_s:.1}s")),
    );
    println!("  finished:  {done_count}/{total}");
    if failed_count > 0 {
        println!("  {}", paint(RED, &format!("failed:    {failed_count}")));
    }
    if canceled_count > 0 {
        println!("  {}", paint(MAGENTA, &format!("canceled:  {canceled_count}")));
    }
    if let Some(err) = &result.error {
        println!("  {} {}", paint(RED, "error:"), err.message);
    }
    println!("  warnings:  {}", result.warnings.len());
    for w in &result.warnings {
        println!("    {}", paint(YELLOW, &format!("⚠ {w}")));
    }
    if !dups.is_empty() {
        println!(
            "  {} {}",
            paint(DIM, "deduped:"),
            paint(DIM, &dups.iter().map(|d| truncate(d, 28)).collect::<Vec<_>>().join(", ")),
        );
    }

    // ------------------------------------------------------ the final tree
    // The whole discovered tree with final icons and colors.

    println!();
    println!(
        "{} {}",
        paint(BOLD, &paint(DIM, " final tree ")),
        paint(DIM, &format!("{total} nodes")),
    );
    for t in &infos {
        print!("{}", tree_row(t));
    }

    std::process::exit(if result.error.is_some() { 1 } else { 0 });
}