//! examples/citations.rs — a hierarchical job.
//!
//! Fetch the seed paper → extract its citations → fan out one fetch task per
//! citation → extract the citations *of those* → fetch the grandchildren,
//! deduplicated against everything already fetched.
//!
//! The shape, in sections (sections run in insertion order, so each section
//! boundary is a barrier — no explicit `.then()` needed):
//!
//!   getting papers (1)
//!   └ extracting citations
//!     └ getting paper 002 … 006        (the fan-out, parallel)
//!       └ extracting citations          (per fetched paper)
//!         └ getting citation N paper 002 …   (grandchildren, dedupe'd)
//!
//! The mock corpus is known up front, and `JobBuilder` is a static builder —
//! so this is a *declared* crawl: the graph is expanded before `start()`, the
//! same way `enqueue_tree` takes a declared wave on the MCP side. A runtime-
//! discovered crawl (the orchestrator reads digests and enqueues children)
//! is the dynamic twin of this example.
//!
//! `cargo run --release --example citations`

use std::{
    collections::HashSet,
    fmt::Write as _,
    time::{Duration, Instant},
};

use mpsc_mcp::job::{JobBuilder, TaskCtx, TaskStatus};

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

fn live_time(t: &mpsc_mcp::job::TaskInfo) -> String {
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

// --------------------------------------------------------------- task defs

/// One node of the declared task tree, kept in registration order so the
/// renderer can indent each row by tree depth.
struct Node {
    name: String,
    depth: usize,
}

async fn fetch_paper(
    ctx: TaskCtx,
    id: u32,
    ms: u64,
    warn_404: bool,
) -> Result<(), mpsc_mcp::job::JobError> {
    ctx.status(&format!("fetching paper {id:03}"));
    tokio::time::sleep(Duration::from_millis(ms / 2)).await;
    if warn_404 {
        ctx.warn("404 error page not found");
    }
    ctx.status("parsing references");
    tokio::time::sleep(Duration::from_millis(ms / 2)).await;
    Ok(())
}

async fn extract_cites(
    ctx: TaskCtx,
    note: String,
    ms: u64,
) -> Result<(), mpsc_mcp::job::JobError> {
    ctx.status("reading reference list");
    tokio::time::sleep(Duration::from_millis(ms)).await;
    ctx.status(&note);
    Ok(())
}

// --------------------------------------------------------------------- main

/// One rendered tree row — shared by the live frame and the final tree.
/// Glyph: green ✔ finished, yellow ⚠ finished-with-warnings, red ✖ errored,
/// magenta ⊘ canceled, yellow ▶ running, dim ○ waiting. Note: the warning
/// text yellow, the error message red, the last status text dim.
fn tree_row(node: &Node, t: &mpsc_mcp::job::TaskInfo) -> String {
    let indent = "  ".repeat(node.depth);
    let branch = if node.depth == 0 { "" } else { "└ " };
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
        paint(CYAN, &format!("{:<30}", node.name)),
        live_time(t),
        note,
    )
}

#[tokio::main]
async fn main() {
    let papers = corpus();

    let mut nodes: Vec<Node> = Vec::new();
    let mut builder = JobBuilder::new().limit_in_flight(LIMIT);

    // wave 0 — the seed paper.
    nodes.push(Node { name: "getting papers (1)".into(), depth: 0 });
    builder = builder
        .section("papers")
        .task("getting papers (1)", |ctx: TaskCtx| async move {
            fetch_paper(ctx, 1, 1400, false).await
        });

    // wave 1 — extract the seed's citations.
    let seed_cites = cites_of(&papers, 1);
    let note = format!("{} citations found", seed_cites.len());
    nodes.push(Node { name: "extracting citations".into(), depth: 1 });
    builder = builder.section("extract").task("extracting citations", move |ctx: TaskCtx| {
        let note = note.clone();
        async move { extract_cites(ctx, note, 700).await }
    });

    // wave 2 — fan out: one fetch per citation, all parallel.
    let mut seen: HashSet<u32> = HashSet::from([1]);
    let mut wave1: Vec<u32> = Vec::new();
    for &c in &seed_cites {
        if seen.insert(c) {
            wave1.push(c);
        }
    }
    builder = builder.section("fetch cited");
    for &c in &wave1 {
        let name = format!("getting paper {c:03}");
        nodes.push(Node { name: name.clone(), depth: 2 });
        let warn_404 = c == 12;
        let ms = (600 + (c % 4) * 250) as u64;
        builder = builder.task(&name, move |ctx: TaskCtx| async move {
            fetch_paper(ctx, c, ms, warn_404).await
        });
    }

    // wave 3 — extract the citations of every fetched paper.
    builder = builder.section("extract cited");
    for &c in &wave1 {
        let cs = cites_of(&papers, c);
        nodes.push(Node { name: "extracting citations".into(), depth: 3 });
        let note = if cs.is_empty() {
            "no citations".to_string()
        } else {
            format!("{} citations found", cs.len())
        };
        builder = builder.task("extracting citations", move |ctx: TaskCtx| {
            let note = note.clone();
            async move { extract_cites(ctx, note, 500).await }
        });
    }

    // wave 4 — fetch the grandchildren, deduped against everything already
    // fetched (paper 007 is cited by both 002 and 003; 008 and 012 by two
    // parents each — the second sighting is dropped, task-runner style).
    let mut dups = Vec::new();
    builder = builder.section("fetch citations");
    for &c in &wave1 {
        for (k, &g) in cites_of(&papers, c).iter().enumerate() {
            if !seen.insert(g) {
                dups.push(g);
                continue;
            }
            let name = format!("getting citation {} paper {c:03}", k + 1);
            nodes.push(Node { name: name.clone(), depth: 4 });
            let warn_404 = g == 12;
            let ms = (600 + (g % 4) * 250) as u64;
            builder = builder.task(&name, move |ctx: TaskCtx| async move {
                fetch_paper(ctx, g, ms, warn_404).await
            });
        }
    }

    let total = nodes.len();
    let handle = builder.start();
    let t0 = Instant::now();
    let mut last_lines: usize = 0;

    // Live frame: the whole declared tree, every node always visible, so the
    // frame height is fixed — rows only change glyph/time/status as the job
    // walks the levels.
    loop {
        let infos = handle.infos();
        let done = infos
            .iter()
            .filter(|i| i.status == TaskStatus::Finished)
            .count();

        let mut frame = String::new();
        let _ = write!(
            frame,
            "{} {}\n  {}  {}  {}  {}\n\n",
            paint(BOLD, "research job"),
            paint(DIM, "papers → citations → papers → citations (deduped)"),
            bar(done, total),
            paint(YELLOW, &format!("running {}", infos.iter().filter(|i| i.status == TaskStatus::Running).count())),
            paint(DIM, &format!("queued {}", total - done - infos.iter().filter(|i| i.status == TaskStatus::Running).count())),
            paint(DIM, &format!("limit {LIMIT}")),
        );

        for (node, t) in nodes.iter().zip(infos.iter()) {
            let _ = write!(frame, "{}", tree_row(node, t));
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
    let done_count = infos.iter().filter(|i| i.status == TaskStatus::Finished).count();
    let failed_count = infos.iter().filter(|i| i.status == TaskStatus::Errored).count();
    let canceled_count = infos.iter().filter(|i| i.status == TaskStatus::Canceled).count();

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
    // The whole declared tree with final icons and colors — the frame's
    // last render, printed for the record.

    println!();
    println!(
        "{} {}",
        paint(BOLD, &paint(DIM, " final tree ")),
        paint(DIM, &format!("{total} nodes")),
    );
    for (node, t) in nodes.iter().zip(infos.iter()) {
        print!("{}", tree_row(node, t));
    }

    std::process::exit(if result.error.is_some() { 1 } else { 0 });
}