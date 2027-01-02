//! examples/pool.rs — the task-runner-example, ported.
//!
//! 100 dummy tasks, each sleeping a deterministic 1–10 seconds, run through
//! the job pool with a limit of 10 in flight. A live frame redraws every
//! 250 ms (the Rust stand-in for the `tasks$` subscription + ticker pair:
//! `JobHandle::infos()` is a snapshot, and the render loop just polls it).
//! The process does not exit until the job drains — i.e. all 100 tasks are
//! done.
//!
//! `cargo run --example pool` — the 10-task limit is the in-flight gate: all
//! 100 tasks are spawned up front and 90 of them park on the semaphore until
//! a slot frees.
//!
//! Run with `--release` or a real terminal for the colorized frame; ANSI
//! codes degrade gracefully in redirect pipes (they just show as escapes —
//! same as the TS original under a non-TTY).

use std::{
    fmt::Write as _,
    time::{Duration, Instant},
};

use mpsc_mcp::job::{JobBuilder, TaskCtx, TaskStatus};

const TOTAL: usize = 100;
const LIMIT: usize = 10;
const BAR_WIDTH: usize = 30;
const RECENT_ROWS: usize = 6;

/// The scripted outcome of one page fetch.
#[derive(Clone, Copy)]
enum Outcome {
    Ok,
    /// 404 before the fetch completes, 500 after it does — both soft warns.
    Warn404,
    Warn500,
    Err500,
}

// ------------------------------------------------------------------- colors
// picocolors, but raw: no dependency. Each helper is a no-op-ish passthrough
// when the terminal is dumb enough to ignore escapes.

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

// ------------------------------------------------------------------- glyphs

fn glyph(status: &TaskStatus) -> &'static str {
    match status {
        TaskStatus::Waiting => "○",
        TaskStatus::Running => "▶",
        TaskStatus::Finished => "✔",
        TaskStatus::Errored => "✖",
        TaskStatus::Canceled => "⊘",
    }
}

/// Roster icon: finished tasks that warned get their own glyph so the
/// warnings are visible at a glance in the final output.
fn roster_glyph(t: &mpsc_mcp::job::TaskInfo) -> &'static str {
    match t.status {
        TaskStatus::Finished if !t.warnings.is_empty() => "⚠",
        _ => glyph(&t.status),
    }
}

fn bar(done: usize) -> String {
    let filled = (done * BAR_WIDTH) / TOTAL;
    paint(CYAN, &"█".repeat(filled)) + &paint(DIM, &"░".repeat(BAR_WIDTH - filled))
}

fn fmt_task_time(ms: u64) -> String {
    format!("{:>5.1}s", ms as f64 / 1000.0)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Live task time: `task_time_ms` is only stamped at completion (the Rust
/// stand-in for task-runner's 1 Hz tick), so running tasks compute elapsed
/// from `start_ms` instead.
fn fmt_live_time(t: &mpsc_mcp::job::TaskInfo, now: i64) -> String {
    match t.status {
        TaskStatus::Running => match t.start_ms {
            Some(start) => fmt_task_time(now.saturating_sub(start).max(0) as u64),
            None => fmt_task_time(t.task_time_ms),
        },
        _ => fmt_task_time(t.task_time_ms),
    }
}

// --------------------------------------------------------------- task defs

/// 100 tasks, durations cycling 1..10s so every duration appears 10 times.
/// Each task sets status text at the halfway mark, exactly like the TS demo.
/// Page 002 warns '404 error page not found' before fetching, page 003 warns
/// '500 internal server error' after — two soft warnings, both on early
/// pages so they land before the error. Page 017 hard-errors partway
/// through: the job cancels on the first task error — warns are soft,
/// the error is fail-fast.
async fn dummy_task(
    ctx: TaskCtx,
    seconds: u64,
    outcome: Outcome,
) -> Result<(), mpsc_mcp::job::JobError> {
    match outcome {
        Outcome::Warn404 => {
            ctx.status("fetching");
            ctx.warn("404 error page not found");
        }
        _ => ctx.status(&format!("pretending to work ({seconds}s)")),
    }
    tokio::time::sleep(Duration::from_millis(seconds * 500)).await;
    match outcome {
        Outcome::Warn500 => ctx.warn("500 internal server error"),
        Outcome::Err500 => {
            ctx.status("upstream returned 500");
            return Err(mpsc_mcp::job::JobError::new("500 internal server error"));
        }
        _ => {}
    }
    ctx.status("finishing up");
    tokio::time::sleep(Duration::from_millis(seconds * 500)).await;
    Ok(())
}

// --------------------------------------------------------------------- main

#[tokio::main]
async fn main() {
    let mut builder = JobBuilder::new().limit_in_flight(LIMIT).section("pool");
    for i in 0..TOTAL {
        let seconds = 1 + (i % 10) as u64;
        let name = format!("get page {:03}", i);
        let outcome = match i {
            2 => Outcome::Warn404,
            3 => Outcome::Warn500,
            17 => Outcome::Err500,
            _ => Outcome::Ok,
        };
        // The closure only needs the position for the duration; the display
        // name is whatever was registered with .task().
        builder = builder.task(&name, move |ctx: TaskCtx| async move {
            dummy_task(ctx, seconds, outcome).await
        });
    }
    let handle = builder.start();

    let t0 = Instant::now();
    let mut last_lines: usize = 0;

    // Live frame: 250 ms ticker polling the infos snapshot. Redraw protocol:
    // cursor up N lines, clear down, print the new frame (log-update's trick).
    loop {
        let infos = handle.infos();
        let done = infos
            .iter()
            .filter(|i| i.status == TaskStatus::Finished)
            .count();
        let failed = infos
            .iter()
            .filter(|i| i.status == TaskStatus::Errored)
            .count();
        let canceled = infos
            .iter()
            .filter(|i| i.status == TaskStatus::Canceled)
            .count();
        let settled = done + failed + canceled;

        let elapsed = t0.elapsed().as_secs_f64();
        let mut frame = String::new();

        let _ = write!(
            frame,
            "{} {} · limit {} in flight · {:.1}s elapsed\n",
            paint(BOLD, " pool example "),
            paint(DIM, &format!("{TOTAL} dummy tasks")),
            LIMIT,
            elapsed,
        );
        let _ = write!(
            frame,
            "{} {}  {}  {}",
            bar(settled),
            paint(BOLD, &format!("{settled}/{TOTAL}")),
            paint(GREEN, &format!("done {done}")),
            if failed > 0 {
                paint(RED, &format!("failed {failed}"))
            } else {
                String::new()
            },
        );
        if canceled > 0 {
            let _ = write!(
                frame,
                "  {}",
                paint(MAGENTA, &format!("canceled {canceled}"))
            );
        }
        let running_count = infos
            .iter()
            .filter(|i| i.status == TaskStatus::Running)
            .count();
        let queued = TOTAL - settled - running_count;
        let _ = write!(
            frame,
            "  {}  {}\n\n",
            paint(YELLOW, &format!("running {running_count}")),
            paint(DIM, &format!("queued {queued}")),
        );

        let _ = write!(
            frame,
            "{}\n",
            paint(
                BOLD,
                &paint(DIM, &format!(" running ({running_count}/{LIMIT}) "))
            )
        );
        let mut running: Vec<_> = infos
            .iter()
            .filter(|i| i.status == TaskStatus::Running)
            .collect();
        running.sort_by_key(|i| i.start_ms.unwrap_or(i.enter_ms));
        // Pad to LIMIT rows with <none> so the frame height never changes
        // mid-run (no jitter while tasks come and go).
        for _ in running.len()..LIMIT {
            let _ = write!(frame, "{}\n", paint(DIM, "  <none>"));
        }
        for t in &running {
            let _ = write!(
                frame,
                "  {} {}  {}  {}\n",
                paint(YELLOW, glyph(&t.status)),
                paint(CYAN, &format!("{:<18}", t.name)),
                fmt_live_time(t, now_ms()),
                paint(DIM, t.status_text.as_deref().unwrap_or("")),
            );
        }

        let _ = write!(
            frame,
            "\n{}\n",
            paint(BOLD, &paint(DIM, " recently finished "))
        );
        let mut recent: Vec<_> = infos
            .iter()
            .filter(|i| i.status == TaskStatus::Finished)
            .collect();
        recent.sort_by_key(|i| std::cmp::Reverse(i.finish_ms.unwrap_or(0)));
        recent.truncate(RECENT_ROWS);
        // Pad to RECENT_ROWS with <none> — same fixed-height contract.
        for _ in recent.len()..RECENT_ROWS {
            let _ = write!(frame, "{}\n", paint(DIM, "  <none>"));
        }
        for t in &recent {
            let _ = write!(
                frame,
                "  {} {} {}  {}\n",
                paint(GREEN, glyph(&t.status)),
                paint(CYAN, &format!("{:<18}", t.name)),
                fmt_task_time(t.task_time_ms),
                paint(DIM, "completed successfully"),
            );
        }

        // Warnings as they land: every task that has emitted one so far,
        // listed with its message.
        let warned: Vec<_> = infos
            .iter()
            .filter(|t| !t.warnings.is_empty())
            .collect();
        let _ = write!(
            frame,
            "\n{}\n",
            paint(
                BOLD,
                &paint(DIM, &format!(" warnings ({}) ", warned.iter().map(|t| t.warnings.len()).sum::<usize>()))
            )
        );
        if warned.is_empty() {
            let _ = write!(frame, "{}\n", paint(DIM, "  (none)"));
        }
        for t in &warned {
            for w in &t.warnings {
                let _ = write!(
                    frame,
                    "  {} {}  {}\n",
                    paint(YELLOW, "⚠"),
                    paint(CYAN, &format!("{:<18}", t.name)),
                    paint(YELLOW, w),
                );
            }
        }

        // log-update: go up last_lines, clear to end of screen, print.
        if last_lines > 0 {
            print!("\x1b[{last_lines}F\x1b[J");
        }
        let line_count = frame.lines().count();
        print!("{frame}");
        last_lines = line_count;

        if handle.finished().is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    // ------------------------------------------------------------- summary

    let result = handle.wait().await;
    print!("\x1b[{last_lines}F\x1b[J");
    println!();

    let total_s = t0.elapsed().as_secs_f64();
    let infos = handle.infos();
    let done_count = infos
        .iter()
        .filter(|i| i.status == TaskStatus::Finished)
        .count();
    let failed_count = infos
        .iter()
        .filter(|i| i.status == TaskStatus::Errored)
        .count();
    let canceled_count = infos
        .iter()
        .filter(|i| i.status == TaskStatus::Canceled)
        .count();

    println!();
    println!(
        "{} {}",
        paint(BOLD, &paint(GREEN, "✔ job complete")),
        paint(DIM, &format!(" in {total_s:.1}s")),
    );
    println!("  finished:  {done_count}/{TOTAL}");
    if failed_count > 0 {
        println!(
            "  {}  (job cancels on first task error)",
            paint(RED, &format!("failed:    {failed_count}"))
        );
    }
    if canceled_count > 0 {
        println!(
            "  {}",
            paint(MAGENTA, &format!("canceled:  {canceled_count}"))
        );
    }
    println!("  cancelled: {}", result.cancelled);
    println!("  warnings:  {}", result.warnings.len());
    // The error that ended the run, printed in full alongside the summary:
    // which task, what it reported, and the cascade it caused.
    if let Some(err) = &result.error {
        let failed_task = infos.iter().find(|i| i.status == TaskStatus::Errored);
        println!();
        println!("  {} {}", paint(BOLD, &paint(RED, "✖ job error")), paint(DIM, "— fail-fast: the job cancels on first task error"));
        match failed_task {
            Some(t) => {
                println!(
                    "    task:    {}{}",
                    paint(CYAN, &t.name),
                    t.status_text
                        .as_deref()
                        .map(|s| format!("  {}", paint(DIM, &format!("(last status: {s})"))))
                        .unwrap_or_default(),
                );
            }
            None => println!("    task:    {}", paint(DIM, "(unknown)")),
        }
        println!("    message: {}", paint(RED, &err.message));
        println!(
            "    cascade: {} canceled before finishing",
            paint(MAGENTA, &canceled_count.to_string()),
        );
    }

    // --------------------------------------------------- final task roster
    // Every task and its final status + message, collected from the job.

    println!();
    println!(
        "{} {}",
        paint(BOLD, &paint(DIM, " final task roster ")),
        paint(DIM, &format!("{} tasks", TOTAL)),
    );
    for t in &infos {
        let (glyph, note) = match t.status {
            TaskStatus::Finished => (
                paint(
                    if t.warnings.is_empty() { GREEN } else { YELLOW },
                    roster_glyph(t),
                ),
                if t.warnings.is_empty() {
                    "completed successfully".to_string()
                } else {
                    paint(YELLOW, &t.warnings.join("; "))
                },
            ),
            TaskStatus::Errored => (
                paint(RED, glyph(&t.status)),
                paint(
                    RED,
                    t.error
                        .as_ref()
                        .map(|e| e.message.as_str())
                        .unwrap_or("errored"),
                ),
            ),
            TaskStatus::Canceled => (
                paint(MAGENTA, glyph(&t.status)),
                if t.start_ms.is_some() {
                    "canceled mid-flight".to_string()
                } else {
                    "canceled before starting".to_string()
                },
            ),
            TaskStatus::Running => (paint(YELLOW, glyph(&t.status)), "running".to_string()),
            TaskStatus::Waiting => (paint(DIM, glyph(&t.status)), "queued".to_string()),
        };
        println!(
            "  {} {} {:>5}  {}",
            glyph,
            paint(CYAN, &format!("{:<18}", t.name)),
            fmt_task_time(t.task_time_ms),
            note,
        );
    }

    std::process::exit(if result.error.is_some() { 1 } else { 0 });
}
