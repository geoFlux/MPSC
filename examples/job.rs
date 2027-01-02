//! examples/job.rs — the task-runner-shaped surface, end to end.
//!
//! A three-section job (fetch → transform → store) over mock work, with the
//! in-flight cap, sequence barriers, per-task status text, warnings, and a
//! progress readout while it runs. `cargo run --example job`.

use std::{
    future::Future,
    pin::Pin,
    time::Duration,
};

use mpsc_mcp::job::{JobBuilder, JobError, TaskCtx};

#[tokio::main]
async fn main() {
    let handle = JobBuilder::new()
        .limit_in_flight(3)
        .section("fetch")
        .task("page-a", mock_fetch("page-a.html", 120))
        .task("page-b", mock_fetch("page-b.html", 90))
        .task("page-c", mock_fetch("page-c.html", 150))
        .then() // all three pages land before the transform runs
        .task("transform", mock_transform())
        .section("store")
        .task("write-index", mock_store("index"))
        .task("write-assets", mock_store("assets"))
        .start();

    // Progress readout while it runs — snapshot polling, no streams.
    loop {
        println!("progress: {}%", handle.progress());
        if handle.finished().is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    println!("\n--- tasks ---");
    for info in handle.infos() {
        let warn = if info.warnings.is_empty() {
            String::new()
        } else {
            format!("  warnings: {:?}", info.warnings)
        };
        println!(
            "  [{:>7}] {}/{} ({} ms){}",
            info.status, info.name, info.section_name, info.task_time_ms, warn
        );
    }

    let result = handle.wait().await;
    println!("\n--- result ---");
    println!("  error:     {:?}", result.error.map(|e| e.message));
    println!("  cancelled: {}", result.cancelled);
    println!("  warnings:  {:?}", result.warnings);
}

/// A fetch-shaped task: status text mid-flight, one warning on the slow page.
fn mock_fetch(name: &'static str, ms: u64) -> impl Fn(TaskCtx) -> Fut {
    move |ctx: TaskCtx| -> Fut {
        let name = name;
        Box::pin(async move {
            ctx.status("connecting");
            tokio::time::sleep(Duration::from_millis(ms)).await;
            ctx.status("streaming body");
            if ms > 100 {
                ctx.warn(format!("{name} was slow ({ms} ms)"));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            Ok(())
        })
    }
}

fn mock_transform() -> impl Fn(TaskCtx) -> Fut {
    |_ctx: TaskCtx| -> Fut {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(60)).await;
            Ok(())
        })
    }
}

fn mock_store(target: &'static str) -> impl Fn(TaskCtx) -> Fut {
    move |_ctx: TaskCtx| -> Fut {
        let _target = target;
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(40)).await;
            Ok(())
        })
    }
}

// The erased task future the builder's TaskFn wraps.
type Fut = Pin<Box<dyn Future<Output = Result<(), JobError>> + Send>>;