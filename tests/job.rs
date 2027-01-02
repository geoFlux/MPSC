//! tests/job.rs — the task-runner port's contract tests.
//!
//! Each test pins one behavior of the historical `task-runner` package
//! (task-list-builder.ts / task-list-runner.ts / job.ts): section ordering,
//! same-sequence parallelism, sequence barriers, the in-flight cap,
//! fail-fast error cancellation, cancel semantics, the status/warn channels,
//! and progress. The last test is the bridge: a job whose tasks drive the
//! `Pipeline` itself — proof that the decoupled core composes with the
//! task-runner-shaped surface without the MCP protocol in sight.

mod common;

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        Mutex,
    },
    time::{Duration, Instant},
};

use common::{FaultyFetcher, make_pipe};
use mpsc_mcp::job::{JobBuilder, JobError, TaskCtx, TaskStatus};

type Log = Arc<Mutex<Vec<String>>>;

fn log() -> Log {
    Arc::new(Mutex::new(Vec::new()))
}

fn note(l: &Log, s: &str) {
    l.lock().unwrap().push(s.to_string());
}

fn take(l: &Log) -> Vec<String> {
    std::mem::take(&mut *l.lock().unwrap())
}

fn ok() -> impl Fn(TaskCtx) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), JobError>> + Send>>
{
    |_ctx: TaskCtx| Box::pin(async { Ok::<(), JobError>(()) })
}

// -------------------------------------------------- section/sequence order

#[tokio::test]
async fn sections_run_in_insertion_order() {
    let l = log();
    let (l1, l2) = (l.clone(), l.clone());
    let h = JobBuilder::new()
        .section("first")
        .task("a", move |_ctx: TaskCtx| {
            let l = l1.clone();
            async move {
                note(&l, "a:start");
                tokio::time::sleep(Duration::from_millis(30)).await;
                note(&l, "a:end");
                Ok(())
            }
        })
        .section("second")
        .task("b", move |_ctx: TaskCtx| {
            let l = l2.clone();
            async move {
                note(&l, "b:start");
                Ok(())
            }
        })
        .start();
    let res = h.wait().await;
    assert_eq!(take(&l), vec!["a:start", "a:end", "b:start"]);
    assert!(res.error.is_none() && !res.cancelled);
}

#[tokio::test]
async fn same_sequence_tasks_run_in_parallel() {
    // Two 150 ms tasks: ~300 ms sequential, ~150 ms parallel.
    let l = log();
    let (l1, l2) = (l.clone(), l.clone());
    let slow = |name: &'static str, l: Log| move |_ctx: TaskCtx| {
        let l = l.clone();
        let name = name;
        async move {
            note(&l, &format!("{name}:start"));
            tokio::time::sleep(Duration::from_millis(150)).await;
            note(&l, &format!("{name}:end"));
            Ok(())
        }
    };
    let h = JobBuilder::new()
        .section("s")
        .task("a", slow("a", l1))
        .task("b", slow("b", l2))
        .start();
    let t = Instant::now();
    h.wait().await;
    let elapsed = t.elapsed();
    assert!(
        elapsed < Duration::from_millis(280),
        "parallel same-sequence tasks should overlap; took {elapsed:?}"
    );
    // Overlap proof, not just timing: both started before either ended.
    let infos = h.infos();
    let a = infos.iter().find(|i| i.name == "a").unwrap();
    let b = infos.iter().find(|i| i.name == "b").unwrap();
    assert!(a.start_ms.unwrap() < b.finish_ms.unwrap());
    assert!(b.start_ms.unwrap() < a.finish_ms.unwrap());
}

#[tokio::test]
async fn then_barrier_runs_next_group_after() {
    let l = log();
    let (l1, l2) = (l.clone(), l.clone());
    let h = JobBuilder::new()
        .section("s")
        .task("a", move |_ctx: TaskCtx| {
            let l = l1.clone();
            async move {
                note(&l, "a:start");
                tokio::time::sleep(Duration::from_millis(60)).await;
                note(&l, "a:end");
                Ok(())
            }
        })
        .then()
        .task("b", move |_ctx: TaskCtx| {
            let l = l2.clone();
            async move {
                note(&l, "b:start");
                Ok(())
            }
        })
        .start();
    h.wait().await;
    assert_eq!(take(&l), vec!["a:start", "a:end", "b:start"]);
    let infos = h.infos();
    assert_eq!(infos[0].sequence, 1);
    assert_eq!(infos[1].sequence, 2);
}

// ------------------------------------------------------------ in-flight cap

#[tokio::test]
async fn limit_in_flight_caps_concurrency() {
    let live = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let mut b = JobBuilder::new().limit_in_flight(2).section("s");
    for i in 0..6 {
        let (live, peak) = (live.clone(), peak.clone());
        b = b.task(&format!("t{i}"), move |_ctx: TaskCtx| {
            let (live, peak) = (live.clone(), peak.clone());
            async move {
                let now = live.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(40)).await;
                live.fetch_sub(1, Ordering::SeqCst);
                Ok(())
            }
        });
    }
    let h = b.start();
    h.wait().await;
    assert!(
        peak.load(Ordering::SeqCst) <= 2,
        "in-flight cap breached: peak {}",
        peak.load(Ordering::SeqCst)
    );
    assert!(peak.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn zero_limit_means_no_cap() {
    // limit 0 (default): all 4 tasks overlap.
    let live = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let mut b = JobBuilder::new().section("s");
    for i in 0..4 {
        let (live, peak) = (live.clone(), peak.clone());
        b = b.task(&format!("t{i}"), move |_ctx: TaskCtx| {
            let (live, peak) = (live.clone(), peak.clone());
            async move {
                let now = live.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(80)).await;
                live.fetch_sub(1, Ordering::SeqCst);
                Ok(())
            }
        });
    }
    let h = b.start();
    h.wait().await;
    assert_eq!(peak.load(Ordering::SeqCst), 4);
}

// ------------------------------------------------------------------ cancel

#[tokio::test]
async fn cancel_aborts_in_flight_and_skips_rest() {
    let l = log();
    let (l1, l2) = (l.clone(), l.clone());
    let h = JobBuilder::new()
        .section("s")
        .task("slow", move |_ctx: TaskCtx| {
            let l = l1.clone();
            async move {
                note(&l, "slow:start");
                tokio::time::sleep(Duration::from_millis(500)).await;
                note(&l, "slow:end");
                Ok(())
            }
        })
        .then()
        .task("later", move |_ctx: TaskCtx| {
            let l = l2.clone();
            async move {
                note(&l, "later:start");
                Ok(())
            }
        })
        .start();
    tokio::time::sleep(Duration::from_millis(50)).await;
    h.cancel();
    let res = h.wait().await;

    assert!(res.cancelled);
    assert!(res.error.is_none());
    assert!(h.is_cancelled());
    let events = take(&l);
    assert_eq!(events, vec!["slow:start"], "aborted task must not reach its end");
    let infos = h.infos();
    assert_eq!(infos[0].status, TaskStatus::Canceled);
    // Never claimed: Canceled without running (no start_ms).
    assert_eq!(infos[1].status, TaskStatus::Canceled);
    assert!(infos[1].start_ms.is_none());
    assert_eq!(h.progress(), 100);
}

// ------------------------------------------------------------------- errors

#[tokio::test]
async fn error_fails_fast_and_surfaces() {
    let l = log();
    let (l1, l2) = (l.clone(), l.clone());
    let h = JobBuilder::new()
        .section("s")
        .task("boom", move |_ctx: TaskCtx| {
            let l = l1.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                note(&l, "boom:error");
                Err(JobError::new("boom"))
            }
        })
        .then()
        .task("slow", move |_ctx: TaskCtx| {
            let l = l2.clone();
            async move {
                note(&l, "slow:start");
                tokio::time::sleep(Duration::from_millis(400)).await;
                Ok(())
            }
        })
        .start();
    let res = h.wait().await;

    assert_eq!(res.error, Some(JobError::new("boom")));
    // Fail-fast: the error cancelled the token, so the job is cancelled too
    // (Job.sync reads isCanceled after the error wiring fires).
    assert!(res.cancelled);
    let infos = h.infos();
    assert_eq!(infos[0].status, TaskStatus::Errored);
    assert_eq!(infos[0].error_count, 1);
    assert_eq!(infos[0].error, Some(JobError::new("boom")));
    assert_eq!(infos[1].status, TaskStatus::Canceled);
    assert_eq!(take(&l), vec!["boom:error"]);
}

// -------------------------------------------------------- status/warn/progress

#[tokio::test]
async fn status_text_and_warnings_flow() {
    let l = log();
    let l1 = l.clone();
    let h = JobBuilder::new()
        .section("s")
        .task("chatty", move |ctx: TaskCtx| {
            let l = l1.clone();
            async move {
                ctx.status("halfway");
                ctx.warn("soft failure one");
                note(&l, "mid");
                ctx.status("done-ish");
                ctx.warn("soft failure two");
                Ok(())
            }
        })
        .start();
    let res = h.wait().await;
    assert_eq!(res.warnings, vec!["soft failure one", "soft failure two"]);
    let info = h.info("chatty").unwrap();
    assert_eq!(info.status_text.as_deref(), Some("done-ish"));
    assert_eq!(info.warnings.len(), 2);
    assert!(info.task_time_ms < 5000);
}

#[tokio::test]
async fn progress_reaches_100() {
    let h = JobBuilder::new()
        .section("s")
        .task("a", ok())
        .then()
        .task("b", ok())
        .start();
    h.wait().await;
    assert_eq!(h.progress(), 100);
}

#[tokio::test]
async fn empty_job_completes_immediately() {
    let h = JobBuilder::new().build().start();
    let res = h.wait().await;
    assert!(res.error.is_none() && !res.cancelled && res.warnings.is_empty());
    assert_eq!(h.progress(), 0); // 0/0 defined as 0
}

#[tokio::test]
async fn multiple_waiters_all_get_the_result() {
    let h = JobBuilder::new()
        .section("s")
        .task("a", ok())
        .start();
    let (w1, w2) = (h.wait(), h.wait());
    let (r1, r2) = tokio::join!(w1, w2);
    assert!(r1.error.is_none() && r2.error.is_none());
}

// ------------------------------------------------------ dynamic expansion

#[tokio::test]
async fn add_task_fans_out_the_next_wave() {
    // Root spawns two children; they join the current section as the next
    // sequence wave — parallel with each other, after the root.
    let l = log();
    let l1 = l.clone();
    let h = JobBuilder::new()
        .section("crawl")
        .task("root", move |ctx: TaskCtx| {
            let l = l1.clone();
            async move {
                note(&l, "root");
                for name in ["b", "c"] {
                    let (l, name) = (l.clone(), name);
                    ctx.add_task(name, move |_ctx: TaskCtx| {
                        let l = l.clone();
                        async move {
                            note(&l, &name);
                            Ok(())
                        }
                    });
                }
                Ok(())
            }
        })
        .start();
    h.wait().await;
    assert_eq!(take(&l), vec!["root", "b", "c"]);
    let infos = h.infos();
    assert_eq!(infos.len(), 3);
    assert_eq!(infos[0].sequence, 1);
    assert_eq!(infos[1].sequence, 2); // siblings share the wave
    assert_eq!(infos[2].sequence, 2);
    assert_eq!(h.total(), 3);
    assert_eq!(h.progress(), 100);
}

#[tokio::test]
async fn add_task_generations_chain_wave_by_wave() {
    // Three generations: root → a1/a2 → a1/1, a2/1. Each generation must
    // drain before the next starts (the wave boundary is a barrier).
    let l = log();
    let l1 = l.clone();
    let h = JobBuilder::new()
        .section("crawl")
        .task("root", move |ctx: TaskCtx| {
            let l = l1.clone();
            async move {
                note(&l, "root");
                for name in ["a1", "a2"] {
                    let (l, name) = (l.clone(), name);
                    ctx.add_task(name, move |ctx: TaskCtx| {
                        let (l, name) = (l.clone(), name);
                        async move {
                            note(&l, &name);
                            let child = format!("{name}/1");
                            let child2 = child.clone();
                            ctx.add_task(&child, move |_ctx: TaskCtx| {
                                let l = l.clone();
                                let child2 = child2.clone();
                                async move {
                                    note(&l, &child2);
                                    Ok(())
                                }
                            });
                            Ok(())
                        }
                    });
                }
                Ok(())
            }
        })
        .start();
    h.wait().await;
    let events = take(&l);
    assert_eq!(events[0], "root");
    assert_eq!(events[1..3].iter().map(|s| s.as_str()).collect::<Vec<_>>().as_slice(), ["a1", "a2"]);
    assert_eq!(events[3..].iter().map(|s| s.as_str()).collect::<Vec<_>>().as_slice(), ["a1/1", "a2/1"]);
    let infos = h.infos();
    assert_eq!(infos.len(), 5);
    assert_eq!(infos[3].sequence, 3);
    assert_eq!(infos[4].sequence, 3);
}

#[tokio::test]
async fn fail_fast_sweeps_unspawned_tasks_to_canceled() {
    // The boom task errors in wave 1 *after* registering a dynamic child;
    // the child and the static section-2 task never reach a wave and must
    // land Canceled without running (the sweep, task-runner's never-claimed
    // gate generalized).
    let l = log();
    let l1 = l.clone();
    let h = JobBuilder::new()
        .section("s1")
        .task("boom", move |ctx: TaskCtx| {
            let l = l1.clone();
            async move {
                note(&l, "boom");
                ctx.add_task("child", ok());
                Err(JobError::new("boom"))
            }
        })
        .section("s2")
        .task("later", ok())
        .start();
    let res = h.wait().await;
    assert_eq!(res.error, Some(JobError::new("boom")));
    assert!(res.cancelled);
    let infos = h.infos();
    assert_eq!(infos.len(), 3);
    assert_eq!(infos[0].status, TaskStatus::Errored);
    assert_eq!(infos[1].status, TaskStatus::Canceled);
    assert!(infos[1].start_ms.is_none());
    assert_eq!(infos[2].status, TaskStatus::Canceled);
    assert!(infos[2].start_ms.is_none());
    assert_eq!(take(&l), vec!["boom"]);
    assert_eq!(h.progress(), 100);
}

// -------------------------------------------------- the bridge: job over pipeline

#[tokio::test]
async fn job_sections_drive_the_pipeline() {
    // Two waves over one Pipeline: section 1 enqueues+drains, section 2
    // reads the counters. The job surface composes with the decoupled core
    // with no MCP protocol anywhere in sight.
    let pipe = make_pipe(FaultyFetcher::new().with("http://x/1", 20), 4, 8, None, None);
    let p1 = pipe.clone();
    let p2 = pipe.clone();

    let h = JobBuilder::new()
        .limit_in_flight(4)
        .section("wave1")
        .task("fetch-wave", move |ctx: TaskCtx| {
            let pipe = p1.clone();
            async move {
                pipe.enqueue(
                    vec!["http://x/1".into(), "http://x/2".into()],
                    Some("bridge test".into()),
                )
                .await;
                // Drain until the generation is exhausted.
                let deadline = Instant::now() + Duration::from_secs(5);
                loop {
                    let rep = pipe.poll(10, 100).await;
                    for item in &rep.items {
                        ctx.warn(format!("wave1: {} → {:?}", item.url, item.status));
                    }
                    if rep.remaining_in_flight == 0 && rep.buffered_in_ring == 0 {
                        break;
                    }
                    if Instant::now() > deadline {
                        ctx.warn("wave1: deadline");
                        break;
                    }
                }
                Ok(())
            }
        })
        .section("wave2")
        .task("inspect", move |_ctx: TaskCtx| {
            let pipe = p2.clone();
            async move {
                let snap = pipe.counter_snapshot();
                assert_eq!(snap.completed, 2, "wave1 should have completed 2 jobs");
                Ok(())
            }
        })
        .start();

    let res = h.wait().await;
    assert!(res.error.is_none(), "{:?}", res.error);
    assert!(!res.cancelled);
    let infos = h.infos();
    let wave1 = infos.iter().find(|i| i.name == "fetch-wave").unwrap();
    assert_eq!(wave1.status, TaskStatus::Finished);
    assert!(
        wave1.warnings.iter().any(|w| w.contains("http://x/1")),
        "wave1 warnings: {:?}",
        wave1.warnings
    );
    assert_eq!(infos[1].status, TaskStatus::Finished);
}