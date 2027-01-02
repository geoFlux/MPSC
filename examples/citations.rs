//! examples/citations.rs — a dynamic hierarchical job.
//!
//! Fetch the seed paper → extract its citations → fan out one fetch task per
//! citation → each fetched paper extracts *its* citations → fan out the
//! grandchildren, deduplicated against everything already fetched.
//!
//! Nothing is declared. The builder has exactly one task — the root. It
//! spawns an extraction child via `TaskCtx::add_task`; every extraction task
//! reads its paper's reference list, dedupes the citations against the
//! seen-set, and fans out one fetch child per new citation; every fetch task
//! spawns its own extraction child when it lands. The graph is discovered at
//! runtime, wave by wave — the generator contract of the crawl machinery
//! (spec §6: yields discovered by the running wave, claimed at the boundary,
//! pulled by the next wave) inside the job surface itself.
//!
//!   getting papers (1)                      ← the only declared task
//!   └ extracting citations
//!     └ getting paper 002 … 006             (the fan-out, parallel)
//!       └ extracting citations              (per fetched paper)
//!         └ getting citation N paper 002 …  (grandchildren, dedupe'd)
//!
//! Depth is the wave number: a task's assigned sequence.
//!
//! `cargo run --release --example citations`

use std::{
    collections::HashSet,
    fmt::Write as _,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use mpsc_mcp::job::{JobBuilder, JobError, TaskCtx, TaskInfo, TaskStatus};

const LIMIT: usize = 4;
const BAR_WIDTH: usize = 30;

// ------------------------------------------------------------------- colors
// Same raw-ANSI palette as pool.rs: picocolors, but no dependency.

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

// ------------------------------------------------------------------- corpus

/// The mock paper graph: (id, title, cited paper ids). Ids 7..12 are leaves.
/// The crawl "discovers" this graph through the extractors — the builder
/// never sees it.
fn corpus() -> Vec<(u32, &'static str, Vec<u32>)> {
    vec![
        (1, "Attention Is All You Need (mostly)", vec![2, 3, 4, 5, 6]),
        (2, "On the Geometry of Attention", vec![7, 8]),
        (3, "Scaling Laws for Goons", vec![7, 9]),
        (4, "Backpressure Considered Harmful", vec![10]),
        (5, "The MPSC Diaries", vec![11, 12]),
        (6, "Ring Buffers and Regret", vec![8, 12]),
        (7, "A Short History of Semaphores", vec![]),
        (8, "tokio::spawn Considered as a Verb", vec![]),
        (9, "Log-Structured Everything", vec![]),
        (10, "Cancel Tokens & Cancellation", vec![]),
        (11, "Digests, Not Payloads", vec![]),
        (12, "The 404 Paper", vec![]),
    ]
}

fn cites_of(papers: &[(u32, &'static str, Vec<u32>)], id: u32) -> Vec<u32> {
    papers
        .iter()
        .find(|(i, _, _)| *i == id)
        .map(|(_, _, c)| c.clone())
        .unwrap_or_default()
}

// ---------------------------------------------------------- crawl task defs
//
// Shared crawl state: the seen-set (dedupe, seeded with the root) and the
// duplicate log. Every spawned task clones the Arcs — the seen-set is the
// crawl's SeenSet from tree.rs, living in the example instead of the runner.

type Papers = Arc<Vec<(u32, &'static str, Vec<u32>)>>;
type Seen = Arc<Mutex<HashSet<u32>>>;
type Dups = Arc<Mutex<Vec<u32>>>;

async fn fetch_paper(
    ctx: TaskCtx,
    id: u32,
    ms: u64,
    warn_404: bool,
) -> Result<(), JobError> {
    ctx.status(&format!("fetching paper {id:03}"));
    tokio::time::sleep(Duration::from_millis(ms / 2)).await;
    if warn_404 {
        ctx.warn("404 error page not found");
    }
    ctx.status("parsing references");
    tokio::time::sleep(Duration::from_millis(ms / 2)).await;
    Ok(())
}

/// Fetch one paper, then spawn its extraction child. This is the fan-out
/// node: it exists only because some extractor discovered this citation.
fn spawn_fetch(ctx: &TaskCtx, name: &str, id: u32, papers: Papers, seen: Seen, dups: Dups) {
    let warn_404 = id == 12;
    let ms = (600 + (id % 4) * 250) as u64;
    ctx.add_task(name, move |ctx: TaskCtx| {
        let (papers, seen, dups) = (papers.clone(), seen.clone(), dups.clone());
        async move {
            fetch_paper(ctx.clone(), id, ms, warn_404).await?;
            spawn_extract(&ctx, id, papers, seen, dups, 500, false);
            Ok(())
        }
    });
}

/// Extract one paper's citations: read the reference list, dedupe the
/// citations against the seen-set (second sightings are logged, task-runner
/// style), and fan out one fetch child per new citation. A leaf paper finds
/// nothing and the crawl stops here.
///
/// `root` marks the seed paper's extraction: its children are the top-level
/// `getting paper NNN` tasks; deeper extractions name theirs
/// `getting citation K paper NNN`.
fn spawn_extract(
    ctx: &TaskCtx,
    id: u32,
    papers: Papers,
    seen: Seen,
    dups: Dups,
    ms: u64,
    root: bool,
) {
    ctx.add_task("extracting citations", move |ctx: TaskCtx| {
        let (papers, seen, dups) = (papers.clone(), seen.clone(), dups.clone());
        async move {
            ctx.status("reading reference list");
            tokio::time::sleep(Duration::from_millis(ms)).await;

            let cites = cites_of(&papers, id);
            if cites.is_empty() {
                ctx.status("no citations");
                return Ok::<(), JobError>(());
            }

            let mut fresh = Vec::new();
            {
                let mut seen = seen.lock().unwrap();
                let mut dups = dups.lock().unwrap();
                for &c in &cites {
                    if seen.insert(c) {
                        fresh.push(c);
                    } else {
                        dups.push(c);
                    }
                }
            }
            ctx.status(&format!("{} citations found", fresh.len()));

            for (k, &c) in fresh.iter().enumerate() {
                let name = if root {
                    format!("getting paper {c:03}")
                } else {
                    format!("getting citation {} paper {id:03}", k + 1)
                };
                spawn_fetch(&ctx, &name, c, papers.clone(), seen.clone(), dups.clone());
            }
            Ok(())
        }
    });
}

// --------------------------------------------------------------------- main

/// One rendered tree row — shared by the live frame and the final tree.
/// Depth is the task's assigned sequence minus one (the wave it was claimed
/// in). Glyph: green ✔ finished, yellow ⚠ finished-with-warnings, red ✖
/// errored, magenta ⊘ canceled, yellow ▶ running, dim ○ waiting. Note: the
/// warning text yellow, the error message red, the last status text dim.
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
        paint(CYAN, &format!("{:<30}", t.name)),
        live_time(t),
        note,
    )
}

#[tokio::main]
async fn main() {
    // Crawl state: the seen-set (seeded with the root) and the dedupe log.
    let papers: Papers = Arc::new(corpus());
    let seen: Seen = Arc::new(Mutex::new(HashSet::from([1])));
    let dups: Dups = Arc::new(Mutex::new(Vec::new()));

    // The whole declared graph: one root task. Everything below it is
    // discovered at runtime.
    let (p, s, d) = (papers.clone(), seen.clone(), dups.clone());
    let handle = JobBuilder::new()
        .limit_in_flight(LIMIT)
        .section("crawl")
        .task("getting papers (1)", move |ctx: TaskCtx| {
            let (papers, seen, dups) = (p.clone(), s.clone(), d.clone());
            async move {
                fetch_paper(ctx.clone(), 1, 1400, false).await?;
                spawn_extract(&ctx, 1, papers, seen, dups, 700, true);
                Ok(())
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

        let mut frame = String::new();
        let _ = write!(
            frame,
            "{} {}\n  {}  {}  {}  {}\n\n",
            paint(BOLD, "research job"),
            paint(DIM, "papers → citations → papers → citations (discovered, deduped)"),
            bar(done, total),
            paint(YELLOW, &format!("running {}", infos.iter().filter(|i| i.status == TaskStatus::Running).count())),
            paint(DIM, &format!("queued {}", total - done - infos.iter().filter(|i| i.status == TaskStatus::Running).count())),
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
        paint(BOLD, &paint(GREEN, "✔ job complete")),
        paint(DIM, &format!(" in {total_s:.1}s")),
    );
    println!("  finished:  {done_count}/{total}");
    if failed_count > 0 {
        println!("  {}  (fail-fast)", paint(RED, &format!("failed:    {failed_count}")));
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
            paint(DIM, &dups.iter().map(|d| format!("{d:03}")).collect::<Vec<_>>().join(", ")),
        );
    }

    // ------------------------------------------------------ the final tree
    // The whole discovered tree with final icons and colors — the frame's
    // last render, printed for the record.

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