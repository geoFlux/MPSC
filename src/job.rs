//! Task-runner-shaped job surface over the pipeline (the public-API port).
//!
//! The historical `task-runner` TypeScript package (AutoVetticAi
//! "MPSC Back pressure LLM Pipeline") had the ergonomics the model kept
//! asking for:
//!
//! ```ts
//! new Job({
//!     upload: { fetchA: () => ..., fetchB: () => ... },  // section
//!     clean:  { ... },
//! })
//! .start()                       // JobInfo: tasks$, progress$, cancelToken, finished$
//! .limitInFlightTasks(4)
//! await job.waitForCompletion()  // JobResult { error, cancelled, warnings }
//! ```
//!
//! Sections run sequentially in insertion order; tasks sharing a *sequence*
//! within a section run in parallel (same-sequence groups are the `Promise.all`
//! rows of `TaskListRunner`); a task that errors cancels the whole job
//! (fail-fast, the `combineLatest → cancelToken.cancel()` wiring in `Job.sync`);
//! and `limitInFlightTasks` caps global concurrency through a reference
//! counter. This module ports that contract — sections, sequences, the
//! in-flight cap, per-task status/warning channels, cancel token, progress —
//! onto Rust idioms:
//!
//! - object-shape descriptions (reflection over keys) become a **fluent
//!   builder**: `.section()` / `.task()` / `.then()` (`.then()` is the
//!   sequence barrier — tasks between barriers share a sequence).
//! - RxJS streams become **snapshots**: `handle.infins()` / `handle.progress()`
//!   polled or awaited, plus `handle.wait()` for completion.
//! - the cancel token is `tokio_util::sync::CancellationToken`; tasks race it
//!   via `tokio::select!`, and a cancelled-or-never-claimed task lands in
//!   `Canceled` without running (task-runner's `if (!isCanceled)` gate).
//! - the in-flight ref counter becomes a `Semaphore` permit.
//!
//! The unit of work is a boxed async closure — `Fn(TaskCtx) -> Future<Output =
//! Result<(), JobError>>`. Like the TS `TaskFunc`, the task's *value* is
//! discarded; only errors, warnings and status text surface. A task that
//! produces data for later tasks writes it to shared state it captured (the
//! pipeline-bridge pattern: one section enqueues-and-drains a wave into the
//! `Pipeline`, the next section reads the digests).
//!
//! This module is deliberately **serde-free**: it is the decoupled core.
//! Wire shapes (tasks-extension statusMessage, progress frames) get projected
//! at the `main.rs` edge like everything else in `wire.rs`.

use std::{
    collections::BTreeMap,
    fmt,
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{SystemTime, UNIX_EPOCH},
};

use tokio::{
    sync::{Semaphore, watch},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

// ------------------------------------------------------------------ errors

/// A task failure. The TS side caught `any`; this carries the message the
/// task chose to surface (errors cancel the whole job, task-runner-style —
/// first error wins, later ones are recorded on their own task only).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobError {
    pub message: String,
}

impl JobError {
    pub fn new(message: impl Into<String>) -> Self {
        Self { message: message.into() }
    }
}

impl fmt::Display for JobError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for JobError {}

impl From<String> for JobError {
    fn from(s: String) -> Self {
        Self::new(s)
    }
}

impl From<&str> for JobError {
    fn from(s: &str) -> Self {
        Self::new(s)
    }
}

// ------------------------------------------------------------------ status

/// Per-task lifecycle state — the `TaskInfo['status']` union of
/// `job-models.ts`, verbatim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskStatus {
    Waiting,
    Running,
    Finished,
    Errored,
    Canceled,
}

impl TaskStatus {
    /// The task-runner wire spelling.
    pub fn as_str(&self) -> &'static str {
        match self {
            TaskStatus::Waiting => "waiting",
            TaskStatus::Running => "running",
            TaskStatus::Finished => "finished",
            TaskStatus::Errored => "errored",
            TaskStatus::Canceled => "canceled",
        }
    }

    fn is_terminal(&self) -> bool {
        matches!(self, TaskStatus::Finished | TaskStatus::Errored | TaskStatus::Canceled)
    }
}

impl fmt::Display for TaskStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A task's live observability record — the `TaskInfo` of `job-models.ts`.
/// Dates become epoch-ms fields; the 1 Hz `taskTime` tick becomes the final
/// elapsed recorded at completion.
#[derive(Debug, Clone)]
pub struct TaskInfo {
    pub name: String,
    pub section_name: String,
    /// Execution sequence: tasks sharing a sequence within a section run in
    /// parallel; ascending sequences run one group after the next.
    pub sequence: u32,
    /// Builder time (task-runner `enterDate`).
    pub enter_ms: i64,
    pub start_ms: Option<i64>,
    pub finish_ms: Option<i64>,
    pub status: TaskStatus,
    /// Latest `ctx.status(...)` text.
    pub status_text: Option<String>,
    pub error_count: u32,
    pub error: Option<JobError>,
    /// Elapsed from start to terminal state, ms.
    pub task_time_ms: u64,
    pub warnings: Vec<String>,
}

// ------------------------------------------------------------------ result

/// The `JobResult` of `job.ts`: first error (if any), the cancelled flag
/// read off the token at completion, and every task's warnings flattened.
#[derive(Debug, Clone)]
pub struct JobResult {
    pub error: Option<JobError>,
    pub cancelled: bool,
    pub warnings: Vec<String>,
}

fn pending() -> JobResult {
    JobResult { error: None, cancelled: false, warnings: Vec::new() }
}

// ------------------------------------------------------------------ context

/// What a task body receives — the `TaskFuncArgs` of `task-list-builder.ts`
/// (`status` / `warn`), plus the cancel checks a long-running Rust task
/// needs beyond the external `select!` race (cooperative cancellation).
#[derive(Clone)]
pub struct TaskCtx {
    state: Arc<JobState>,
    index: usize,
}

impl TaskCtx {
    pub fn name(&self) -> String {
        self.state.infos.lock().unwrap()[self.index].name.clone()
    }

    /// Update the task's status text (task-runner `args.status(...)`).
    pub fn status(&self, text: &str) {
        self.state.infos.lock().unwrap()[self.index].status_text = Some(text.to_string());
    }

    /// Record a warning (task-runner `args.warn(...)`; the `Warning` class
    /// collapses to its message string here).
    pub fn warn(&self, warning: impl Into<String>) {
        self.state.infos.lock().unwrap()[self.index].warnings.push(warning.into());
    }

    /// Cooperative cancel check — for task bodies that poll or loop and want
    /// to abort between steps instead of being dropped at the next await.
    pub fn is_cancelled(&self) -> bool {
        self.state.cancel.is_cancelled()
    }

    /// The job's cancel token, for composing with other races.
    pub fn token(&self) -> CancellationToken {
        self.state.cancel.clone()
    }
}

// ------------------------------------------------------------------ internals

/// A task-runner `TaskFn`: boxed future, erased value (unit output), Send
/// across the spawn boundary.
type TaskFuture = Pin<Box<dyn Future<Output = Result<(), JobError>> + Send>>;
type TaskFn = Arc<dyn Fn(TaskCtx) -> TaskFuture + Send + Sync>;

#[derive(Clone)]
struct TaskDef {
    index: usize,
    name: String,
    section: String,
    seq: u32,
    run: TaskFn,
}

struct JobState {
    /// Parallel to the def list; index-addressed so tasks update their own
    /// slot without a lookup.
    infos: Mutex<Vec<TaskInfo>>,
    cancel: CancellationToken,
    /// First error seen — job fail-fast (the TS `error` variable).
    first_error: Mutex<Option<JobError>>,
    done: watch::Sender<JobResult>,
    /// Set immediately before `done.send` so `finished()` never mistakes the
    /// placeholder for a result.
    done_sent: AtomicBool,
}

// ------------------------------------------------------------------ builder

/// Fluent builder for a job — the `TaskListBuilder` surface. Chain shape:
///
/// ```no_run
/// # use mpsc_mcp::job::{JobBuilder, JobError, TaskCtx};
/// # fn fetch(_ctx: TaskCtx) -> impl std::future::Future<Output = Result<(), JobError>> { async { Ok::<(), JobError>(()) } }
/// # fn zip(_ctx: TaskCtx) -> impl std::future::Future<Output = Result<(), JobError>> { async { Ok::<(), JobError>(()) } }
/// let job = JobBuilder::new()
///     .limit_in_flight(4)
///     .section("pages")
///         .task("a", fetch)
///         .task("b", fetch)   // same sequence as "a" → runs in parallel
///         .then()             // sequence barrier: next task waits for the group
///         .task("c", fetch)
///     .section("zip")
///         .task("z", zip)
///     .build();
/// ```
pub struct JobBuilder {
    defs: Vec<TaskDef>,
    /// 0 = no limit (task-runner's `maxInFlightTasks: 0`).
    max_in_flight: usize,
    section: String,
    seq: u32,
}

impl Default for JobBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl JobBuilder {
    pub fn new() -> Self {
        Self { defs: Vec::new(), max_in_flight: 0, section: String::new(), seq: 1 }
    }

    /// Cap the number of tasks running in parallel across the whole job
    /// (`limitInFlightTasks`). 0 disables the cap.
    pub fn limit_in_flight(mut self, n: usize) -> Self {
        self.max_in_flight = n;
        self
    }

    /// Start a new section. Sections run sequentially in insertion order;
    /// the sequence counter resets to 1 per section (task-runner groups by
    /// `sectionName` and reduces them in `Object.keys` order).
    pub fn section(mut self, name: &str) -> Self {
        self.section = name.to_string();
        self.seq = 1;
        self
    }

    /// Add a task to the current section at the current sequence.
    pub fn task<F, Fut>(mut self, name: &str, f: F) -> Self
    where
        F: Fn(TaskCtx) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), JobError>> + Send + 'static,
    {
        let run: TaskFn = Arc::new(move |ctx: TaskCtx| Box::pin(f(ctx)));
        self.defs.push(TaskDef {
            index: self.defs.len(),
            name: name.to_string(),
            section: self.section.clone(),
            seq: self.seq,
            run,
        });
        self
    }

    /// Sequence barrier — tasks added after this run *after* everything at
    /// the previous sequence has finished (the next `Promise.all` row of
    /// `runTasksBySequence`).
    pub fn then(mut self) -> Self {
        self.seq += 1;
        self
    }

    pub fn build(self) -> Job {
        Job { defs: self.defs, max_in_flight: self.max_in_flight }
    }

    /// `build()` + `start()` — the one-call createJob shape.
    pub fn start(self) -> JobHandle {
        self.build().start()
    }
}

// ------------------------------------------------------------------ job

/// A built job: the task list plus the in-flight cap. `start()` is
/// non-blocking — it spawns the runner and hands back a `JobHandle`, the
/// `JobInfo` analogue (snapshot observability instead of streams).
pub struct Job {
    defs: Vec<TaskDef>,
    max_in_flight: usize,
}

impl Job {
    /// Spawn the runner. The task-runner's `JobAlreadyStarted` /
    /// `JobAlreadyCompleted` guards are structural here: `start` consumes
    /// the builder/job, so a second start has nothing to consume.
    pub fn start(self) -> JobHandle {
        let total = self.defs.len();
        let enter = now_ms();
        let infos = self
            .defs
            .iter()
            .map(|d| TaskInfo {
                name: d.name.clone(),
                section_name: d.section.clone(),
                sequence: d.seq,
                enter_ms: enter,
                start_ms: None,
                finish_ms: None,
                status: TaskStatus::Waiting,
                status_text: None,
                error_count: 0,
                error: None,
                task_time_ms: 0,
                warnings: Vec::new(),
            })
            .collect();
        let (done, done_rx) = watch::channel(pending());
        let state = Arc::new(JobState {
            infos: Mutex::new(infos),
            cancel: CancellationToken::new(),
            first_error: Mutex::new(None),
            done,
            done_sent: AtomicBool::new(false),
        });
        tokio::spawn(run_all(Arc::clone(&state), self.defs, self.max_in_flight));
        JobHandle { state, done: done_rx, total }
    }
}

/// One task's run — port of `Task.run` in `task-list-builder.ts`: take an
/// in-flight permit, mark Running, race the body against cancellation,
/// record the outcome (the `try/catch/finally` becomes match arms; the
/// permit guard is the `finally` decrement).
async fn run_one(state: Arc<JobState>, def: TaskDef, sem: Option<Arc<Semaphore>>) {
    let _permit = match sem.as_ref() {
        Some(s) => s.acquire().await.ok(),
        None => None,
    };

    // Cancelled before claiming: the task never ran (task-runner's
    // `if (!cancelToken.isCanceled())` gate) but still lands terminal.
    if state.cancel.is_cancelled() {
        let mut infos = state.infos.lock().unwrap();
        let info = &mut infos[def.index];
        info.status = TaskStatus::Canceled;
        info.finish_ms = Some(now_ms());
        return;
    }

    let started = tokio::time::Instant::now();
    {
        let mut infos = state.infos.lock().unwrap();
        let info = &mut infos[def.index];
        info.status = TaskStatus::Running;
        info.start_ms = Some(now_ms());
    }

    let ctx = TaskCtx { state: Arc::clone(&state), index: def.index };
    // External race, as in Task.run: Promise.race([cancel, runMethod(...)]).
    // A cooperative body may also poll ctx.is_cancelled() between steps.
    let outcome = tokio::select! {
        r = (def.run)(ctx) => Some(r),
        _ = state.cancel.cancelled() => None,
    };
    let elapsed_ms = started.elapsed().as_millis() as u64;

    let mut infos = state.infos.lock().unwrap();
    let info = &mut infos[def.index];
    info.finish_ms = Some(now_ms());
    info.task_time_ms = elapsed_ms;
    match outcome {
        Some(Ok(())) => info.status = TaskStatus::Finished,
        Some(Err(e)) => {
            info.status = TaskStatus::Errored;
            info.error_count = 1;
            info.error = Some(e.clone());
            drop(infos);
            // Fail-fast: first error cancels the job (Job.sync's error
            // subscriber); every not-yet-run task lands Canceled.
            let mut fe = state.first_error.lock().unwrap();
            if fe.is_none() {
                *fe = Some(e);
            }
            state.cancel.cancel();
        }
        None => info.status = TaskStatus::Canceled,
    }
}

/// The `TaskListRunner`: sections in insertion order (sequential), sequence
/// groups ascending within a section, same-sequence tasks in parallel
/// (JoinSet — the `Promise.all` row), then the aggregate `JobResult`.
async fn run_all(state: Arc<JobState>, defs: Vec<TaskDef>, max_in_flight: usize) {
    let sem = if max_in_flight > 0 {
        Some(Arc::new(Semaphore::new(max_in_flight)))
    } else {
        None
    };

    let mut sections: Vec<String> = Vec::new();
    for d in &defs {
        if !sections.contains(&d.section) {
            sections.push(d.section.clone());
        }
    }

    for sec in sections {
        let mut seqs: BTreeMap<u32, Vec<usize>> = BTreeMap::new();
        for (idx, d) in defs.iter().enumerate() {
            if d.section == sec {
                seqs.entry(d.seq).or_default().push(idx);
            }
        }
        for (_seq, idxs) in seqs {
            let mut set = JoinSet::new();
            for idx in idxs {
                set.spawn(run_one(Arc::clone(&state), defs[idx].clone(), sem.clone()));
            }
            while let Some(joined) = set.join_next().await {
                let _ = joined; // per-task outcomes live in TaskInfo, not here
            }
        }
    }

    let warnings = state
        .infos
        .lock()
        .unwrap()
        .iter()
        .flat_map(|i| i.warnings.clone())
        .collect();
    let result = JobResult {
        error: state.first_error.lock().unwrap().clone(),
        cancelled: state.cancel.is_cancelled(),
        warnings,
    };
    state.done_sent.store(true, Ordering::SeqCst);
    let _ = state.done.send(result);
}

// ------------------------------------------------------------------ handle

/// The running job's observability + control surface — the `JobInfo` of
/// `job.ts`. `tasks$`/`progress$` become snapshot methods (poll what you
/// need; nothing streams until a wire edge projects it); `cancelToken`
/// becomes `cancel()`; `finished$` becomes `finished()`/`wait()`.
pub struct JobHandle {
    state: Arc<JobState>,
    done: watch::Receiver<JobResult>,
    total: usize,
}

impl JobHandle {
    /// Snapshot of every task's info, in builder order.
    pub fn infos(&self) -> Vec<TaskInfo> {
        self.state.infos.lock().unwrap().clone()
    }

    /// One task's info by name (first match).
    pub fn info(&self, name: &str) -> Option<TaskInfo> {
        self.state
            .infos
            .lock()
            .unwrap()
            .iter()
            .find(|i| i.name == name)
            .cloned()
    }

    /// Completion percentage — `Math.floor(complete / total * 100)` of
    /// `Job.sync`'s progress subscription.
    pub fn progress(&self) -> u8 {
        let infos = self.state.infos.lock().unwrap();
        if self.total == 0 {
            return 0;
        }
        let done = infos.iter().filter(|i| i.status.is_terminal()).count();
        ((done * 100 / self.total).min(100)) as u8
    }

    /// Cancel the job (the token). In-flight tasks abort at their next await
    /// point via the select race; not-yet-run tasks land `Canceled` without
    /// running.
    pub fn cancel(&self) {
        self.state.cancel.cancel();
    }

    pub fn is_cancelled(&self) -> bool {
        self.state.cancel.is_cancelled()
    }

    /// Non-blocking peek: `Some(result)` once the runner has finished.
    pub fn finished(&self) -> Option<JobResult> {
        if self.state.done_sent.load(Ordering::SeqCst) {
            Some(self.done.borrow().clone())
        } else {
            None
        }
    }

    /// Await completion (task-runner `waitForCompletion`). Multiple callers
    /// may wait; each clone sees the send exactly once.
    pub async fn wait(&self) -> JobResult {
        let mut rx = self.done.clone();
        // changed() on a fresh clone waits for the *next* send; the Err arm
        // covers a runner that unwound without publishing.
        if rx.changed().await.is_ok() {
            rx.borrow_and_update().clone()
        } else {
            self.state.done.borrow().clone()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_strings_match_task_runner() {
        assert_eq!(TaskStatus::Waiting.as_str(), "waiting");
        assert_eq!(TaskStatus::Running.as_str(), "running");
        assert_eq!(TaskStatus::Finished.as_str(), "finished");
        assert_eq!(TaskStatus::Errored.as_str(), "errored");
        assert_eq!(TaskStatus::Canceled.as_str(), "canceled");
    }

    #[test]
    fn builder_assigns_sections_and_sequences() {
        let job = JobBuilder::new()
            .section("upload")
            .task("a", |_| async { Ok::<(), JobError>(()) })
            .task("b", |_| async { Ok::<(), JobError>(()) })
            .then()
            .task("c", |_| async { Ok::<(), JobError>(()) })
            .section("clean")
            .task("d", |_| async { Ok::<(), JobError>(()) })
            .build();
        let got: Vec<(&str, &str, u32)> =
            job.defs.iter().map(|d| (d.name.as_str(), d.section.as_str(), d.seq)).collect();
        assert_eq!(
            got,
            vec![
                ("a", "upload", 1),
                ("b", "upload", 1),
                ("c", "upload", 2),
                ("d", "clean", 1), // sequence resets per section
            ]
        );
    }
}