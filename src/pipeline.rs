//! RingBufferPipeline core.
//!
//! Topology (spec 01, §2):
//!
//! ```text
//! [backlog VecDeque] ──pop──> K worker tasks (bounded pool)
//!                                 │  fetch -> digest -> store offload
//!                                 ▼
//!                    MPSC bounded ring (tokio mpsc, cap M)
//!                    send().await parks producers when full
//!                                 │
//!                                 ▼  single reader
//!                    poll_completed(max_items, wait_ms) drain
//! ```
//!
//! * Producers: K Tokio tasks pull jobs from the backlog; a worker that
//!   finishes job #3 immediately claims job #11. Fast jobs never wait on
//!   slow ones.
//! * Ring: `tokio::sync::mpsc::channel(M)`. When the ring is full,
//!   `send().await` parks the producer until the reader drains — that park
//!   *is* the backpressure barrier.
//! * Consumer: one reader (`poll_completed`) behind a `Mutex<Receiver>`,
//!   first item under `timeout(wait_ms)`, remainder via `try_recv`.
//! * Cancellation: `tokio_util::sync::CancellationToken`, one per
//!   "generation". `cancel_queue` cancels the current token, drops the
//!   backlog, flushes unread ring slots, and swaps in a fresh token so a
//!   later `enqueue_downloads` respawns the pool.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicUsize, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::{Duration, Instant};

use serde::Serialize;
use tokio::sync::{mpsc, Mutex, Notify};
use tokio_util::sync::CancellationToken;

use crate::fetch::Summarizer;
use crate::store::{Store, StoredPayload};
use crate::tasks::{GEN_CANCELLED, GEN_FAILED, GEN_PAUSED, GEN_RUNNING};
use crate::tree::{CrawlBudget, ChildItem, ErrorPolicy, Generator, SeenSet, TaskError};

/// Heartbeat buffer capacity (drop-oldest). Generous: heartbeats are small and
/// the orchestrator drains them on every poll.
const HEARTBEAT_CAP: usize = 256;

/// Result of one fetch attempt, fetcher-agnostic (injected for tests).
#[derive(Debug, Clone)]
pub enum FetchOutcome {
    Ok {
        http_status: u16,
        bytes: u64,
        text: String,
    },
    /// Non-2xx response; body discarded.
    Http { http_status: u16, bytes: u64 },
    Error { message: String },
}

/// Something that can turn a job into an outcome. `HttpFetcher` in
/// production; `FakeFetcher` (delay table) in unit tests.
///
/// Boxed future rather than `async fn` in trait: the worker loop is
/// `tokio::spawn`ed, and an AFIT's opaque future carries no `Send`
/// guarantee across the spawn boundary.
pub trait Fetcher: Send + Sync {
    fn fetch<'a>(&'a self, job: &'a Job) -> Pin<Box<dyn Future<Output = FetchOutcome> + Send + 'a>>;
}

#[derive(Debug, Clone)]
pub struct Job {
    pub id: i64,
    pub url: String,
    pub enqueued_at: Instant,
    /// §6 tree metadata — levels below the root (blast radius / budget).
    pub depth: usize,
    /// The job id that yielded this job, once known.
    pub parent_id: Option<i64>,
    /// DOI, when the child carried one (seen-set key).
    pub doi: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Ok,
    Http,
    Error,
}

/// One slot of the ring buffer. Deliberately compact: the full text was
/// offloaded to SQLite; this is the 100–200 token digest the orchestrator
/// reads (spec 01, Constraint 2).
#[derive(Debug, Clone, Serialize)]
pub struct JobResult {
    pub job_id: i64,
    pub url: String,
    pub status: JobStatus,
    pub http_status: Option<u16>,
    pub bytes: Option<u64>,
    pub elapsed_ms: u64,
    pub digest: String,
    /// §6 tree depth of the source job (blast radius).
    pub depth: usize,
    /// §6.7 error carrier — populated on a non-Ok outcome. The task puts
    /// what it wants; the model classifies by reading it.
    pub error: Option<TaskError>,
}

/// One push-model heartbeat on the observability channel — the taskrunner
/// `tasks$` analogue (throughput-vs-responsiveness §8). Workers push these as
/// jobs claim and publish; the poll drains them so the orchestrator sees
/// "task#N started &lt;url&gt;" with felt speed. Fire-and-forget: a full buffer
/// drops the oldest, so a heartbeat never parks a worker the way the result
/// ring's backpressure does.
#[derive(Debug, Clone, Serialize)]
pub struct Heartbeat {
    /// Monotonic sequence number (ordering across generations).
    pub seq: u64,
    pub job_id: i64,
    pub url: String,
    pub event: HeartbeatEvent,
    /// Populated on Finished.
    pub status: Option<JobStatus>,
    /// Populated on Finished.
    pub elapsed_ms: Option<u64>,
    pub at_ms: i64,
    /// Pre-formatted line — "task#123 started &lt;url&gt;" — ready to print.
    pub text: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HeartbeatEvent {
    Started,
    Finished,
}

#[derive(Debug, Default)]
pub struct Counters {
    /// Jobs sitting in the backlog, not yet claimed.
    pub queued: AtomicUsize,
    /// Jobs currently held by a worker (fetching, summarizing, or parked
    /// on a full ring).
    pub running: AtomicUsize,
    /// Completed results sitting unread in the ring buffer.
    pub buffered: AtomicUsize,
    /// Lifetime totals.
    pub completed: AtomicUsize,
    pub cancelled: AtomicUsize,
    /// Job id allocator (monotonic across generations).
    pub next_id: AtomicI64,
    /// Worker tasks currently alive (spawned through the current or a
    /// parked generation). Resource-leak tracking (SQLite lesson: the
    /// harnesses track resources on every run): after a cancel lands and
    /// every worker observes the cancelled token, this must return to 0;
    /// a leaked worker would show up here on the next generation.
    pub live_workers: AtomicUsize,
    /// Errors observed this generation — the tripwire + `poll_until` input.
    pub errors: AtomicUsize,
}

/// The monitor's read-only view of the counters (§5): everything the task
/// row's `progress` field carries, serialized on every tick that changes.
#[derive(Debug, Clone, Serialize)]
pub struct CounterSnapshot {
    pub queued: usize,
    pub running: usize,
    pub buffered: usize,
    pub completed: usize,
    pub cancelled: usize,
    pub errors: usize,
    pub heartbeats_total: u64,
    pub live_workers: usize,
}

#[derive(Debug, Clone)]
pub struct PipelineConfig {
    /// Default producer pool size (spec: K). Per-enqueue `workers`
    /// overrides it for the generation that enqueue spawns.
    pub workers: usize,
    /// Ring capacity (spec: M, default 32).
    pub ring_cap: usize,
    /// Max chars kept in the ring-buffer digest.
    pub preview_chars: usize,
    /// §6.2: the job id the first job of this pipeline mints. main.rs
    /// seeds it from `store.max_job_id() + 1` on restart so ids never
    /// repeat; 0 on a fresh store (and in tests) keeps the historical
    /// first-id-0 behavior.
    pub job_id_seed: i64,
}

impl Default for PipelineConfig {
    fn default() -> Self {
        Self {
            workers: 16,
            ring_cap: 32,
            preview_chars: 1200,
            job_id_seed: 0,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct EnqueueReport {
    pub queued: usize,
    pub status: &'static str,
    pub workers: usize,
    pub ring_capacity: usize,
    pub backlog_total: usize,
}

#[derive(Debug, Serialize)]
pub struct PollReport {
    /// Drained entries, in arrival (out-of-order) sequence.
    pub items: Vec<JobResult>,
    pub drained: usize,
    /// queued + running: work not yet in the reader's hands.
    pub remaining_in_flight: usize,
    pub buffered_in_ring: usize,
    pub queued_in_backlog: usize,
    pub running: usize,
    pub completed_total: usize,
    /// Push-model heartbeats drained since the last poll — the observability
    /// channel (taskrunner tasks$ analogue). Each heartbeat is seen once.
    pub heartbeats: Vec<Heartbeat>,
    /// True when a `notifications/cancelled` frame aborting this request
    /// ended the poll cooperatively (the handler's request-scope cancel
    /// path, proposal §4.5) — nothing was drained, the queue state stands.
    pub cancelled: bool,
}

#[derive(Debug, Serialize)]
pub struct CancelReport {
    pub reason: Option<String>,
    /// Jobs that were queued or running when the cancel landed.
    pub cancelled_in_flight: usize,
    /// Unread ring slots flushed (their payloads stay in SQLite).
    pub flushed_from_ring: usize,
    /// Backlog entries dropped (workers stopped claiming).
    pub backlog_dropped: usize,
    pub completed_total: usize,
}

/// A `poll_until` wake condition (§6.7 monitoring). The orchestrator says
/// *what* to wait for instead of polling in a loop: errors crossing a
/// threshold, the queue draining, or the first item.
#[derive(Debug, Clone, Copy)]
pub enum PollCondition {
    /// Wake once at least `n` errors have been observed.
    ErrorsAtLeast(usize),
    /// Wake once nothing is in flight and the ring is empty.
    Drained,
    /// Wake on the first completed item.
    AnyItem,
}

/// RAII holder for the `running` counter. A worker increments on claim
/// and the guard decrements on drop — including when the fetch future
/// panics mid-flight (a panicked task would otherwise leak the count and
/// strand the poll response at `running > 0` forever).
struct RunningGuard {
    counters: Arc<Counters>,
}

impl Drop for RunningGuard {
    fn drop(&mut self) {
        self.counters.running.fetch_sub(1, Ordering::SeqCst);
    }
}

/// RAII holder for `live_workers` — decrements when the worker task exits
/// (or unwinds), so a leaked worker is observable via `counters()`.
struct WorkerGuard {
    counters: Arc<Counters>,
}

impl Drop for WorkerGuard {
    fn drop(&mut self) {
        self.counters.live_workers.fetch_sub(1, Ordering::SeqCst);
    }
}

pub struct Pipeline<F: Fetcher + 'static> {
    cfg: PipelineConfig,
    fetcher: Arc<F>,
    store: Option<Arc<Store>>,
    summarizer: Option<Arc<Summarizer>>,
    /// Optional steering text for worker-level summarization.
    task_prompt: Mutex<Option<String>>,
    backlog: Mutex<VecDeque<Job>>,
    notify: Arc<Notify>,
    ring_tx: mpsc::Sender<JobResult>,
    ring_rx: Mutex<mpsc::Receiver<JobResult>>,
    /// Current generation's cancel token (swapped on cancel_queue).
    cancel: Mutex<CancellationToken>,
    /// Target pool size (per-enqueue `workers` override, else config
    /// default). Tasks spawn up to it and retire down to it; the live
    /// worker counter is the source of truth for which way to move.
    desired_workers: AtomicUsize,
    /// How many surplus workers should retire. Set on shrink; consumed
    /// at the top of a worker's loop iteration, before it claims, so a
    /// retiring worker holds no job.
    retire_budget: AtomicUsize,

    // ---- §6 dynamic task tree ----
    /// Per-crawl seen-set (DOI + URL dedupe). Reset with the generation.
    seen: Mutex<SeenSet>,
    /// Crawl-local budget (model-decided depth, total children).
    budget: Mutex<CrawlBudget>,
    /// Active error policy (set per enqueue / crawl).
    policy: Mutex<ErrorPolicy>,
    /// Tripwire threshold — errors before auto-pause (§6.7).
    tripwire_errors: AtomicUsize,
    /// Pause flag — suspend in place (§6.7). Workers and the drain park.
    paused: AtomicBool,
    /// Seen-set armed: a plain enqueue pushes every URL; a crawl (or an
    /// enqueue that opted in) dedupes against the seen-set.
    dedupe: AtomicBool,
    /// Wakes parked workers and the drain on resume.
    pause_notify: Notify,
    /// Children the crawl has enqueued (budget accounting).
    crawl_spent: AtomicUsize,

    // ---- push-model heartbeat (taskrunner tasks$ analogue) ----
    /// Bounded observability channel. Workers push heartbeats fire-and-forget;
    /// the poll drains them so the orchestrator sees "task#N started &lt;url&gt;"
    /// with felt speed (perceived responsiveness). Drop-oldest when full — a
    /// heartbeat never parks a worker (unlike the result ring's backpressure).
    heartbeats: Mutex<VecDeque<Heartbeat>>,
    /// Monotonic heartbeat sequence allocator.
    heartbeat_seq: AtomicU64,
    /// Lifetime heartbeats emitted.
    heartbeats_total: AtomicU64,
    /// True-push notifier: once wired (`set_notify_tx`), each heartbeat is also
    /// mirrored onto this channel and emitted as a `notifications/message`
    /// frame on stdio. Forward-compatible — the poll-field (the Heartbeat
    /// buffer) stays the delivery that works today; this is the push path a
    /// harness client that surfaces notifications would consume.
    notify_tx: OnceLock<mpsc::Sender<Heartbeat>>,

    counters: Arc<Counters>,

    // ---- tasks / generation state (proposal §5) ----
    /// Generation state for the tasks extension: `GEN_RUNNING` (0),
    /// `GEN_PAUSED` (1), `GEN_FAILED` (2), `GEN_CANCELLED` (3) — the
    /// monitor maps these (plus counters) onto task statuses.
    gen_state: AtomicU8,
    /// Nothing more will arrive from a generator: a plain enqueue (no
    /// crawl drain alive) or a finished crawl drain. The task monitor's
    /// completion condition (work-done, not ring-empty — a client that
    /// never polls must not keep a task `working` forever).
    drain_done: AtomicBool,
    /// A crawl drain task is alive (spawn_crawl .. crawl_drain exit).
    drain_alive: AtomicBool,
    /// Why the generation is paused (pause_queue reason / tripwire line) —
    /// bridges onto the task's `statusMessage` while `input_required`.
    paused_reason: StdMutex<Option<String>>,
    /// §6.2: the queue_id tag for payloads (enqueue_downloads param;
    /// NULL = default generation).
    queue_id: StdMutex<Option<String>>,

    // ---- request-scope cancel (proposal §4.5) ----
    /// Fires when a `notifications/cancelled` frame names a live request;
    /// the poll-family handlers select on it and abort cooperatively.
    request_cancel: Arc<Notify>,
    /// The request id the last cancel notification named (the handler
    /// matches it against its own request id before aborting).
    cancelled_request_id: AtomicI64,
}

impl<F: Fetcher> Pipeline<F> {
    pub fn new(
        cfg: PipelineConfig,
        fetcher: F,
        store: Option<Arc<Store>>,
        summarizer: Option<Arc<Summarizer>>,
    ) -> Arc<Self> {
        let (ring_tx, ring_rx) = mpsc::channel(cfg.ring_cap.max(1));
        let want = cfg.workers.max(1);
        let seed = cfg.job_id_seed;
        let p = Arc::new(Self {
            cfg,
            fetcher: Arc::new(fetcher),
            store,
            summarizer,
            task_prompt: Mutex::new(None),
            backlog: Mutex::new(VecDeque::new()),
            notify: Arc::new(Notify::new()),
            ring_tx,
            ring_rx: Mutex::new(ring_rx),
            cancel: Mutex::new(CancellationToken::new()),
            desired_workers: AtomicUsize::new(want),
            retire_budget: AtomicUsize::new(0),

            seen: Mutex::new(SeenSet::new()),
            budget: Mutex::new(CrawlBudget::new()),
            policy: Mutex::new(ErrorPolicy::default()),
            tripwire_errors: AtomicUsize::new(0),
            paused: AtomicBool::new(false),
            dedupe: AtomicBool::new(false),
            pause_notify: Notify::new(),
            crawl_spent: AtomicUsize::new(0),

            heartbeats: Mutex::new(VecDeque::new()),
            heartbeat_seq: AtomicU64::new(0),
            heartbeats_total: AtomicU64::new(0),
            notify_tx: OnceLock::new(),

            counters: Arc::new(Counters::default()),

            gen_state: AtomicU8::new(GEN_RUNNING),
            // A fresh pipeline with no crawl armed: nothing will arrive
            // until an enqueue (which flips drain_done back off only via
            // spawn_crawl).
            drain_done: AtomicBool::new(true),
            drain_alive: AtomicBool::new(false),
            paused_reason: StdMutex::new(None),
            queue_id: StdMutex::new(None),

            request_cancel: Arc::new(Notify::new()),
            cancelled_request_id: AtomicI64::new(0),
        });
        // §6.2: seed the job-id allocator (first id this pipeline mints).
        p.counters.next_id.store(seed.max(0), Ordering::SeqCst);
        p
    }

    pub fn counters(&self) -> &Arc<Counters> {
        &self.counters
    }

    /// Wire the true-push notifier. Heartbeats pushed after this are also
    /// mirrored onto the notifier channel and emitted as `notifications/message`
    /// frames on stdio (the push path); the poll-field (the Heartbeat buffer)
    /// remains the delivery that works today. First wiring wins (OnceLock).
    pub fn set_notify_tx(&self, tx: mpsc::Sender<Heartbeat>) {
        let _ = self.notify_tx.set(tx);
    }

    // ---- tasks / generation-state accessors (proposal §5) --------------

    /// The monitor's read-only counter view (task `progress` field).
    pub fn counter_snapshot(&self) -> CounterSnapshot {
        CounterSnapshot {
            queued: self.counters.queued.load(Ordering::SeqCst),
            running: self.counters.running.load(Ordering::SeqCst),
            buffered: self.counters.buffered.load(Ordering::SeqCst),
            completed: self.counters.completed.load(Ordering::SeqCst),
            cancelled: self.counters.cancelled.load(Ordering::SeqCst),
            errors: self.counters.errors.load(Ordering::SeqCst),
            heartbeats_total: self.heartbeats_total.load(Ordering::SeqCst),
            live_workers: self.counters.live_workers.load(Ordering::SeqCst),
        }
    }

    /// Current generation state (`crate::tasks::GEN_*`).
    pub fn gen_state(&self) -> u8 {
        self.gen_state.load(Ordering::SeqCst)
    }

    /// Nothing more will arrive from a generator (see `drain_done`).
    pub fn drain_done(&self) -> bool {
        self.drain_done.load(Ordering::SeqCst)
    }

    /// The request-scope cancel notify (proposal §4.5): the reader task
    /// fires it on `notifications/cancelled`; poll handlers select on it.
    pub fn request_cancel_notify(&self) -> &Arc<Notify> {
        &self.request_cancel
    }

    /// The request id the last cancel notification named.
    pub fn cancelled_request_id(&self) -> &AtomicI64 {
        &self.cancelled_request_id
    }

    /// Latest heartbeat's ready-to-print text — the tasks extension's
    /// `statusMessage` bridge.
    pub async fn latest_heartbeat_text(&self) -> Option<String> {
        self.heartbeats.lock().await.back().map(|hb| hb.text.clone())
    }

    /// The last `n` heartbeat texts, newest last — `tasks/get`'s
    /// `statusMessages` tail.
    pub async fn heartbeat_texts(&self, n: usize) -> Vec<String> {
        let buf = self.heartbeats.lock().await;
        let start = buf.len().saturating_sub(n);
        buf.iter().skip(start).map(|hb| hb.text.clone()).collect()
    }

    /// Why the generation is paused (set by `pause_with_reason` / the
    /// tripwire; cleared by `resume` and `cancel`).
    pub async fn paused_reason(&self) -> Option<String> {
        self.paused_reason.lock().unwrap().clone()
    }

    /// §6.2: tag payloads written from now on with this queue id.
    pub fn set_queue_id(&self, q: Option<String>) {
        *self.queue_id.lock().unwrap() = q;
    }

    /// Queue URLs and (re)spawn the worker pool. Returns immediately —
    /// the producers run as background tasks; results surface through
    /// `poll`.
    ///
    /// Takes `self: &Arc<Self>` because spawning workers hands each task
    /// its own owned `Arc` (the worker loop lives as long as the
    /// generation).
    pub async fn enqueue(
        self: &Arc<Self>,
        urls: Vec<String>,
        task_prompt: Option<String>,
    ) -> EnqueueReport {
        self.enqueue_workers(urls, task_prompt, None).await
    }

    /// Queue URLs and size the pool. `workers` overrides the configured
    /// size for the generation this enqueue spawns: extra tasks spawn
    /// immediately; fewer retire surplus tasks (after their current
    /// job). The live worker counter decides which way the pool moves.
    ///
    /// Takes `self: &Arc<Self>` because spawning workers hands each task
    /// its own owned `Arc` (the worker loop lives as long as the
    /// generation).
    pub async fn enqueue_workers(
        self: &Arc<Self>,
        urls: Vec<String>,
        task_prompt: Option<String>,
        workers: Option<usize>,
    ) -> EnqueueReport {
        let want = workers.unwrap_or(self.cfg.workers).max(1);
        // --- §6 seen-set + budget filter -------------------------------
        // Every URL becomes a depth-0 ChildItem; the per-crawl seen-set
        // dedupes (DOI + URL) and the budget bounds the total. A fresh
        // generation has an empty seen-set and an unbounded budget, so a
        // plain enqueue passes everything (backward compatible).
        let mut jobs: Vec<Job> = Vec::new();
        {
            let mut seen = self.seen.lock().await;
            let budget = self.budget.lock().await;
            let mut spent = self.crawl_spent.load(Ordering::SeqCst);
            let dedupe = self.dedupe.load(Ordering::SeqCst);
            for url in urls {
                let child = ChildItem::url(url);
                // Seen-set dedupe is a crawl feature: armed by the crawl
                // (spawn_crawl / configure_crawl) or an opted-in enqueue. A
                // plain enqueue pushes every URL (backward compatible).
                if dedupe && !seen.insert_if_new(&child) {
                    continue;
                }
                if !budget.allows(&child, spent) {
                    break;
                }
                let id = self.counters.next_id.fetch_add(1, Ordering::SeqCst);
                jobs.push(Job {
                    id,
                    url: child.url,
                    enqueued_at: Instant::now(),
                    depth: child.depth,
                    parent_id: child.parent_id,
                    doi: child.doi,
                });
                spent += 1;
            }
            self.crawl_spent.store(spent, Ordering::SeqCst);
        }
        let queued_n = jobs.len();
        let backlog_total = {
            let mut b = self.backlog.lock().await;
            for j in jobs {
                b.push_back(j);
                self.counters.queued.fetch_add(1, Ordering::SeqCst);
            }
            b.len()
        };
        if let Some(p) = task_prompt {
            *self.task_prompt.lock().await = Some(p);
        }
        // --- pool sizing ----------------------------------------------
        // Requests are sequential over stdio, so load-then-act is not
        // racy in practice.
        self.desired_workers.store(want, Ordering::SeqCst);
        let live = self.counters.live_workers.load(Ordering::SeqCst);
        if live < want {
            // Spawn the shortfall, binding each task to the generation
            // token in effect now: a task first polled after a cancel
            // swapped the token would otherwise bind to the new
            // generation and linger (leak, caught by
            // three_generations_no_worker_leak).
            let token = self.cancel.lock().await.clone();
            for _ in live..want {
                let me = Arc::clone(self);
                let token = token.clone();
                tokio::spawn(async move { me.worker_loop(token).await });
            }
        } else if live > want {
            // Shrink: surplus workers retire at the top of their next
            // iteration, before claiming — they hold no job.
            self.retire_budget.store(live - want, Ordering::SeqCst);
        }
        // Wake idle workers (they may be parked on an empty backlog).
        // Every worker enables its Notified future before locking the
        // backlog, so a notify landing after the unlock still finds the
        // item on re-check — no lost-wakeup window.
        self.notify.notify_waiters();
        // --- tasks: this enqueue is a fresh generation. A plain enqueue
        // (no drain task alive) means nothing more will arrive from a
        // generator once the backlog empties.
        self.gen_state.store(GEN_RUNNING, Ordering::SeqCst);
        if !self.drain_alive.load(Ordering::SeqCst) {
            self.drain_done.store(true, Ordering::SeqCst);
        }
        EnqueueReport {
            queued: queued_n,
            status: "running",
            workers: want,
            ring_capacity: self.cfg.ring_cap,
            backlog_total,
        }
    }

    /// Single-reader drain. Waits up to `wait_ms` for the first completed
    /// item, then takes up to `max_items` more that are already buffered.
    pub async fn poll(&self, max_items: usize, wait_ms: u64) -> PollReport {
        let mut items: Vec<JobResult> = Vec::new();
        {
            let mut rx = self.ring_rx.lock().await;
            let first = if wait_ms > 0 {
                tokio::time::timeout(Duration::from_millis(wait_ms), rx.recv())
                    .await
                    .ok()
                    .flatten()
            } else {
                rx.try_recv().ok()
            };
            if let Some(item) = first {
                self.counters.buffered.fetch_sub(1, Ordering::SeqCst);
                items.push(item);
                while items.len() < max_items {
                    match rx.try_recv() {
                        Ok(item) => {
                            self.counters.buffered.fetch_sub(1, Ordering::SeqCst);
                            items.push(item);
                        }
                        Err(_) => break,
                    }
                }
            }
        }
        let heartbeats: Vec<Heartbeat> = {
            let mut buf = self.heartbeats.lock().await;
            buf.drain(..).collect()
        };
        let drained = items.len();
        let (queued, running, buffered, completed) = self.snapshot_counters();
        PollReport {
            items,
            drained,
            remaining_in_flight: queued + running,
            buffered_in_ring: buffered,
            queued_in_backlog: queued,
            running,
            completed_total: completed,
            heartbeats,
            cancelled: false,
        }
    }

    /// Early-exit steering: cancel the current generation, drop the
    /// backlog, flush unread ring slots, arm a fresh token for the next
    /// enqueue.
    pub async fn cancel(&self, reason: Option<String>) -> CancelReport {
        let (queued, running, _b, completed) = self.snapshot_counters();
        let in_flight = queued + running;

        // Swap in a fresh generation token and cancel the old one.
        let old_token = {
            let mut c = self.cancel.lock().await;
            let old = c.clone();
            *c = CancellationToken::new();
            old
        };
        old_token.cancel();

        // Drop the backlog: remaining jobs are pointless once the
        // orchestrator has its answer.
        let backlog_dropped = {
            let mut b = self.backlog.lock().await;
            let n = b.len();
            b.clear();
            n
        };
        self.counters.queued.fetch_sub(backlog_dropped, Ordering::SeqCst);
        self.counters.cancelled.fetch_add(in_flight, Ordering::SeqCst);

        // Flush unread ring slots (payloads already offloaded to SQLite).
        let mut flushed = 0usize;
        {
            let mut rx = self.ring_rx.lock().await;
            while rx.try_recv().is_ok() {
                flushed += 1;
            }
        }
        if flushed > 0 {
            self.counters.buffered.fetch_sub(flushed, Ordering::SeqCst);
        }

        // --- §6 generation reset: a cancel ends the crawl, so the next
        // enqueue starts fresh — clear the seen-set, crawl accounting,
        // error count, and any pause.
        self.seen.lock().await.clear();
        self.crawl_spent.store(0, Ordering::SeqCst);
        self.counters.errors.store(0, Ordering::SeqCst);
        self.paused.store(false, Ordering::SeqCst);
        *self.paused_reason.lock().unwrap() = None;

        // --- tasks: this generation is cancelled (terminal — the next
        // enqueue starts a fresh one).
        self.gen_state.store(GEN_CANCELLED, Ordering::SeqCst);

        // Park the generation: workers observe the cancelled token and
        // exit (live_workers → 0); the next enqueue spawns up to its
        // requested size. Wake workers blocked on the (now empty)
        // backlog so they observe the cancellation promptly.
        self.notify.notify_waiters();

        CancelReport {
            reason,
            cancelled_in_flight: in_flight,
            flushed_from_ring: flushed,
            backlog_dropped,
            completed_total: completed,
        }
    }

    fn snapshot_counters(&self) -> (usize, usize, usize, usize) {
        (
            self.counters.queued.load(Ordering::SeqCst),
            self.counters.running.load(Ordering::SeqCst),
            self.counters.buffered.load(Ordering::SeqCst),
            self.counters.completed.load(Ordering::SeqCst),
        )
    }

    /// Push one heartbeat onto the observability channel (fire-and-forget).
    /// Drop-oldest when the buffer is full — a heartbeat never parks a worker.
    async fn push_heartbeat(
        &self,
        job_id: i64,
        url: &str,
        event: HeartbeatEvent,
        status: Option<JobStatus>,
        elapsed_ms: Option<u64>,
    ) {
        let seq = self.heartbeat_seq.fetch_add(1, Ordering::SeqCst);
        let hb = Heartbeat {
            seq,
            job_id,
            url: url.to_string(),
            event,
            status,
            elapsed_ms,
            at_ms: now_ms(),
            text: heartbeat_text(job_id, event, url, status, elapsed_ms),
        };
        // True-push: mirror onto the notifier channel (fire-and-forget). A full
        // channel drops the frame — the buffer below still holds the heartbeat
        // for the poll-field, so only the push copy is lost, never the data.
        if let Some(tx) = self.notify_tx.get() {
            let _ = tx.try_send(hb.clone());
        }
        let mut buf = self.heartbeats.lock().await;
        if buf.len() >= HEARTBEAT_CAP {
            buf.pop_front();
        }
        buf.push_back(hb);
        self.heartbeats_total.fetch_add(1, Ordering::SeqCst);
    }

    /// Consume one retire-budget slot (shrink). True → this worker
    /// should exit. `try_update` keeps the budget from going negative
    /// when several surplus workers retire at once.
    fn try_retire(&self) -> bool {
        self.retire_budget
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                if n > 0 { Some(n - 1) } else { None }
            })
            .is_ok()
    }

    /// One producer: claim jobs until the generation is cancelled. The
    /// generation token is bound at spawn time (see `enqueue`) so a task
    /// first polled after a cancel cannot bind to the new generation.
    async fn worker_loop(self: Arc<Self>, token: CancellationToken) {
        let _wg = WorkerGuard {
            counters: Arc::clone(&self.counters),
        };
        self.counters.live_workers.fetch_add(1, Ordering::SeqCst);
        loop {
            // --- retire check (shrink) -------------------------------
            // Surplus workers (live > desired) retire here, before
            // claiming, so a retiring worker holds no job.
            if self.try_retire() {
                return;
            }
            // --- pause check (§6.7) -----------------------------------
            // Suspend in place: a paused worker stops claiming (jobs already
            // in flight finish and publish); it parks on the pause notify
            // until `resume` or cancellation. Enable *before* the check so a
            // resume landing mid-check still wakes us (no lost-wakeup
            // window — same discipline as the backlog notify).
            let pn = self.pause_notify.notified();
            tokio::pin!(pn);
            pn.as_mut().enable();
            if self.paused.load(Ordering::SeqCst) && !token.is_cancelled() {
                tokio::select! {
                    _ = pn => {}
                    _ = token.cancelled() => {}
                }
                if token.is_cancelled() {
                    return;
                }
                continue;
            }
            // --- claim next job -------------------------------------
            let job = loop {
                // Enable *before* locking the backlog so any notify_waiters
                // landing after this point wakes us (no lost-wakeup window).
                // `enable()` returns bool and registers synchronously.
                let notified = self.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let popped = {
                    let mut b = self.backlog.lock().await;
                    if token.is_cancelled() {
                        None
                    } else {
                        b.pop_front()
                    }
                };
                match popped {
                    Some(j) => break j,
                    None => {
                        if token.is_cancelled() {
                            return;
                        }
                        // Retire check (shrink) again: a woken worker with
                        // budget pending retires here instead of parking —
                        // a parked worker only re-checks on wake, and the
                        // shrink's wake already fired.
                        if self.try_retire() {
                            return;
                        }
                        // Park on either wake source: the Notify broadcast
                        // (enqueue/cancel) or the token itself. A waiter
                        // registered via enable() carries no waker, and
                        // notify_waiters pops waker-less waiters without
                        // waking them (tokio notify.rs inner_notify_waiters)
                        // — the token arm makes the park cancel-proof. The
                        // loop top re-checks the token either way.
                        tokio::select! {
                            _ = notified => {}
                            _ = token.cancelled() => {}
                        }
                    }
                }
            };

            self.counters.queued.fetch_sub(1, Ordering::SeqCst);
            self.counters.running.fetch_add(1, Ordering::SeqCst);
            // --- push-model heartbeat: the task announces as it starts ---
            self.push_heartbeat(job.id, &job.url, HeartbeatEvent::Started, None, None)
                .await;
            // Held until end of iteration (or panic unwind): a producer
            // parked on a full ring is still in flight, not free.
            let _run_guard = RunningGuard {
                counters: Arc::clone(&self.counters),
            };

            // Concurrency is bounded by the live task count (the retire
            // check runs before claiming, so a retiring worker claims
            // nothing); no separate semaphore.

            let started = Instant::now();
            let outcome = tokio::select! {
                o = self.fetcher.fetch(&job) => o,
                _ = token.cancelled() => {
                    // Job abandoned mid-flight; cancel()'s in_flight
                    // snapshot already counted it. Guard drops on continue.
                    continue;
                }
            };
            let elapsed_ms = started.elapsed().as_millis() as u64;

            // --- digest + offload ------------------------------------
            let (status, http_status, bytes, digest, error) = match outcome {
                FetchOutcome::Ok {
                    http_status,
                    bytes,
                    text,
                } => {
                    let mut digest = crate::fetch::make_digest(&text, self.cfg.preview_chars);
                    if let Some(sum) = self.summarize_if_enabled(&job, &text).await {
                        digest = format!("{sum}\n\n— preview —\n{digest}");
                    }
                    if let Some(store) = &self.store {
                        let sp = StoredPayload {
                            job_id: job.id,
                            url: job.url.clone(),
                            status: "ok",
                            http_status: Some(http_status as i64),
                            bytes: bytes as i64,
                            fetched_at_ms: now_ms(),
                            elapsed_ms: elapsed_ms as i64,
                            task_prompt: self.task_prompt.lock().await.clone(),
                            text,
                            queue_id: self.queue_id.lock().unwrap().clone(),
                        };
                        if let Err(e) = store.put(sp).await {
                            crate::logln!(
                                "store put failed job={}: {e}",
                                job.id
                            );
                        }
                    }
                    (JobStatus::Ok, Some(http_status), Some(bytes), digest, None)
                }
                FetchOutcome::Http { http_status, bytes } => (
                    JobStatus::Http,
                    Some(http_status),
                    Some(bytes),
                    format!("HTTP {http_status} (body discarded)"),
                    Some(TaskError::new(format!("HTTP {http_status}"))),
                ),
                FetchOutcome::Error { message } => (
                    JobStatus::Error,
                    None,
                    None,
                    format!("fetch error: {message}"),
                    Some(TaskError::new(message)),
                ),
            };

            let is_error = error.is_some();
            let result = JobResult {
                job_id: job.id,
                url: job.url.clone(),
                status,
                http_status,
                bytes,
                elapsed_ms,
                digest,
                depth: job.depth,
                error,
            };

            // --- publish to the ring (backpressure point) -------------
            // `completed` and `buffered` both count on successful publish:
            // a producer parked on a full ring is `running`, not yet done.
            let sent = tokio::select! {
                r = self.ring_tx.send(result) => r.is_ok(),
                _ = token.cancelled() => false,
            };
            if sent {
                self.counters.completed.fetch_add(1, Ordering::SeqCst);
                self.counters.buffered.fetch_add(1, Ordering::SeqCst);
                // --- push-model heartbeat: the task announces as it finishes ---
                self.push_heartbeat(job.id, &job.url, HeartbeatEvent::Finished, Some(status), Some(elapsed_ms))
                    .await;
                // --- §6 error policy (after publish, so the item drains) --
                if is_error {
                    self.counters.errors.fetch_add(1, Ordering::SeqCst);
                    let policy = *self.policy.lock().await;
                    match policy {
                        ErrorPolicy::FailFast => {
                            // Stop the generation; the ring keeps the error
                            // (and anything completed) so it drains.
                            self.fail_fast().await;
                        }
                        ErrorPolicy::Tripwire => {
                            let n = self.counters.errors.load(Ordering::SeqCst);
                            let threshold = self.tripwire_errors.load(Ordering::SeqCst);
                            if threshold > 0 && n >= threshold {
                                // Suspend in place — and as far as the
                                // tasks extension is concerned, the client
                                // is now asked for input (resume or cancel).
                                self.pause_with_reason(Some(format!(
                                    "tripwire: {n} errors ≥ {threshold}"
                                )));
                                crate::logln!("tripwire: {n} errors ≥ {threshold} — paused");
                            }
                        }
                        ErrorPolicy::Continue => {}
                    }
                }
            }
            // _run_guard drops here (or on panic/cancel unwind) → running--
        }
    }

    async fn summarize_if_enabled(&self, job: &Job, text: &str) -> Option<String> {
        let sum = self.summarizer.as_ref()?;
        let prompt = self.task_prompt.lock().await.clone();
        match sum.summarize(job, text, prompt.as_deref()).await {
            Some(s) => Some(s),
            None => {
                crate::logln!("summarizer failed job={} — plain digest", job.id);
                None
            }
        }
    }

    // ---- §6 dynamic task tree ----------------------------------------

    /// Set the crawl configuration: budget (model-decided depth + total
    /// children) and error policy (with the tripwire threshold). Call
    /// before `enqueue` / `spawn_crawl`.
    pub async fn configure_crawl(
        &self,
        budget: CrawlBudget,
        policy: ErrorPolicy,
        tripwire_errors: usize,
        dedupe: bool,
    ) {
        *self.budget.lock().await = budget;
        *self.policy.lock().await = policy;
        self.tripwire_errors.store(tripwire_errors, Ordering::SeqCst);
        self.dedupe.store(dedupe, Ordering::SeqCst);
    }

    /// Pause the generation **in place** (§6.7): workers stop claiming at
    /// their next job boundary (in-flight fetches finish and publish), the
    /// crawl drain suspends its generator, and the backlog holds. Suspend,
    /// not cancel — `resume` picks up exactly where things stopped.
    pub fn pause(&self) {
        self.pause_with_reason(None);
    }

    /// Pause with a reason — the tasks extension bridges it onto the
    /// task's `statusMessage` while the task reads `input_required`.
    pub fn pause_with_reason(&self, reason: Option<String>) {
        self.paused.store(true, Ordering::SeqCst);
        if let Some(r) = reason {
            *self.paused_reason.lock().unwrap() = Some(r);
        }
        if self.gen_state.load(Ordering::SeqCst) == GEN_RUNNING {
            self.gen_state.store(GEN_PAUSED, Ordering::SeqCst);
        }
    }

    /// Resume a paused generation: wake the drain and any workers parked on
    /// the pause notify.
    pub fn resume(&self) {
        self.paused.store(false, Ordering::SeqCst);
        if self.gen_state.load(Ordering::SeqCst) == GEN_PAUSED {
            self.gen_state.store(GEN_RUNNING, Ordering::SeqCst);
        }
        *self.paused_reason.lock().unwrap() = None;
        self.pause_notify.notify_waiters();
        self.notify.notify_waiters();
    }

    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::SeqCst)
    }

    /// Fail-fast stop: cancel the generation token, drop the backlog, and
    /// wake workers — but keep the ring, so the error (and anything already
    /// completed) drains to the reader. Cancel, minus the ring flush.
    async fn fail_fast(&self) {
        // --- tasks: the generation is failed (terminal).
        self.gen_state.store(GEN_FAILED, Ordering::SeqCst);
        let old = {
            let mut c = self.cancel.lock().await;
            let o = c.clone();
            *c = CancellationToken::new();
            o
        };
        old.cancel();
        let dropped = {
            let mut b = self.backlog.lock().await;
            let n = b.len();
            b.clear();
            n
        };
        self.counters.queued.fetch_sub(dropped, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    /// Spawn a generator-driven crawl (spec §6.3 / §6.5.4 — the runner-driven
    /// expansion; the orchestrator-driven primary is just `enqueue`). A drain
    /// task pulls children from the generator, dedupes against the seen-set,
    /// respects the budget, and pushes jobs into the backlog, waking workers.
    /// The generator's suspension state is preserved, so a `pause` suspends
    /// it in place.
    pub async fn spawn_crawl<G: Generator + 'static>(
        self: &Arc<Self>,
        generator: G,
        budget: CrawlBudget,
        policy: ErrorPolicy,
        tripwire_errors: usize,
    ) -> tokio::task::JoinHandle<()> {
        self.configure_crawl(budget, policy, tripwire_errors, true)
            .await;
        // Fresh crawl accounting for this generation.
        self.seen.lock().await.clear();
        self.crawl_spent.store(0, Ordering::SeqCst);
        // --- tasks: a drain task is now alive; work may keep arriving
        // until it finishes (tasks.rs §5.2 completion condition).
        self.drain_alive.store(true, Ordering::SeqCst);
        self.drain_done.store(false, Ordering::SeqCst);
        // The drain pushes jobs into the backlog; make sure a pool exists to
        // claim them (spawn_crawl may be the generation's first entry point).
        let live = self.counters.live_workers.load(Ordering::SeqCst);
        let want = self.desired_workers.load(Ordering::SeqCst).max(1);
        if live < want {
            let token = self.cancel.lock().await.clone();
            for _ in live..want {
                let me = Arc::clone(self);
                let token = token.clone();
                tokio::spawn(async move { me.worker_loop(token).await });
            }
        }
        let token = self.cancel.lock().await.clone();
        let me = Arc::clone(self);
        tokio::spawn(async move { me.crawl_drain(generator, token).await })
    }

    /// The crawl drain: pull → dedupe → budget → enqueue, until the generator
    /// is exhausted, the budget is spent, or the generation is cancelled.
    async fn crawl_drain<G: Generator>(
        self: Arc<Self>,
        mut generator: G,
        token: CancellationToken,
    ) {
        loop {
            if token.is_cancelled() {
                break;
            }
            // Suspend in place while paused (§6.7). Enable before the check so
            // a resume landing mid-check still wakes the drain.
            while !token.is_cancelled() {
                let pn = self.pause_notify.notified();
                tokio::pin!(pn);
                pn.as_mut().enable();
                if !self.paused.load(Ordering::SeqCst) {
                    break;
                }
                tokio::select! {
                    _ = pn => {}
                    _ = token.cancelled() => {}
                }
            }
            if token.is_cancelled() {
                break;
            }
            let Some(child) = generator.next() else {
                break; // generator exhausted
            };
            // Seen-set dedupe (DOI + URL).
            {
                let mut seen = self.seen.lock().await;
                if !seen.insert_if_new(&child) {
                    continue;
                }
            }
            // Budget (model-decided depth + total children).
            let spent = self.crawl_spent.load(Ordering::SeqCst);
            {
                let budget = self.budget.lock().await;
                if !budget.allows(&child, spent) {
                    break;
                }
            }
            let id = self.counters.next_id.fetch_add(1, Ordering::SeqCst);
            let job = Job {
                id,
                url: child.url,
                enqueued_at: Instant::now(),
                depth: child.depth,
                parent_id: child.parent_id,
                doi: child.doi,
            };
            {
                let mut b = self.backlog.lock().await;
                b.push_back(job);
            }
            self.counters.queued.fetch_add(1, Ordering::SeqCst);
            self.crawl_spent.fetch_add(1, Ordering::SeqCst);
            // Wake idle workers (they may be parked on an empty backlog).
            self.notify.notify_waiters();
        }
        // The drain is done (exhausted, budget spent, or cancelled): no
        // more work will arrive from the generator.
        self.drain_alive.store(false, Ordering::SeqCst);
        self.drain_done.store(true, Ordering::SeqCst);
    }

    /// Condition-based wake (§6.7 monitoring): wait until `cond` holds (or
    /// `wait_ms` elapses), collecting completed items as they land, then
    /// report. The orchestrator says *what* to wait for instead of polling in
    /// a loop.
    pub async fn poll_until(
        &self,
        cond: PollCondition,
        max_items: usize,
        wait_ms: u64,
    ) -> PollReport {
        let deadline = Instant::now() + Duration::from_millis(wait_ms);
        let mut collected: Vec<JobResult> = Vec::new();
        loop {
            if self.condition_holds(&cond, &collected) {
                break;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            let mut rx = self.ring_rx.lock().await;
            match tokio::time::timeout(left, rx.recv()).await {
                Ok(Some(item)) => {
                    self.counters.buffered.fetch_sub(1, Ordering::SeqCst);
                    collected.push(item);
                    while collected.len() < max_items {
                        match rx.try_recv() {
                            Ok(item) => {
                                self.counters.buffered.fetch_sub(1, Ordering::SeqCst);
                                collected.push(item);
                            }
                            Err(_) => break,
                        }
                    }
                }
                Ok(None) => break, // ring closed
                Err(_) => {} // slice elapsed; loop re-checks cond + deadline
            }
        }
        let heartbeats: Vec<Heartbeat> = {
            let mut buf = self.heartbeats.lock().await;
            buf.drain(..).collect()
        };
        let drained = collected.len();
        let (queued, running, buffered, completed) = self.snapshot_counters();
        PollReport {
            items: collected,
            drained,
            remaining_in_flight: queued + running,
            buffered_in_ring: buffered,
            queued_in_backlog: queued,
            running,
            completed_total: completed,
            heartbeats,
            cancelled: false,
        }
    }

    fn condition_holds(&self, cond: &PollCondition, collected: &[JobResult]) -> bool {
        match cond {
            PollCondition::ErrorsAtLeast(n) => {
                self.counters.errors.load(Ordering::SeqCst) >= *n
            }
            PollCondition::Drained => {
                let (q, r, b, _) = self.snapshot_counters();
                q + r == 0 && b == 0
            }
            PollCondition::AnyItem => !collected.is_empty(),
        }
    }
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// The pre-formatted heartbeat line — the "task#N started <url>" printout the
/// orchestrator reads for felt speed (perceived responsiveness, §8).
fn heartbeat_text(
    job_id: i64,
    event: HeartbeatEvent,
    url: &str,
    status: Option<JobStatus>,
    elapsed_ms: Option<u64>,
) -> String {
    let verb = match event {
        HeartbeatEvent::Started => "started",
        HeartbeatEvent::Finished => "finished",
    };
    match (event, status, elapsed_ms) {
        (HeartbeatEvent::Finished, Some(s), Some(e)) => {
            format!("task#{job_id} {verb} {url} — {} {e}ms", status_str(s))
        }
        _ => format!("task#{job_id} {verb} {url}"),
    }
}

fn status_str(s: JobStatus) -> &'static str {
    match s {
        JobStatus::Ok => "ok",
        JobStatus::Http => "http",
        JobStatus::Error => "error",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    /// FakeFetcher: per-URL sleep table, optional failures.
    struct FakeFetcher {
        delays: HashMap<String, u64>,
        fail: Vec<String>,
    }

    impl FakeFetcher {
        fn new() -> Self {
            Self {
                delays: HashMap::new(),
                fail: Vec::new(),
            }
        }
        fn with(mut self, url: &str, delay_ms: u64) -> Self {
            self.delays.insert(url.to_string(), delay_ms);
            self
        }
        fn failing(mut self, url: &str) -> Self {
            self.fail.push(url.to_string());
            self
        }
    }

    impl Fetcher for FakeFetcher {
        fn fetch<'a>(
            &'a self,
            job: &'a Job,
        ) -> Pin<Box<dyn Future<Output = FetchOutcome> + Send + 'a>> {
            Box::pin(async move {
                if let Some(d) = self.delays.get(&job.url) {
                    tokio::time::sleep(Duration::from_millis(*d)).await;
                }
                if self.fail.iter().any(|f| f == &job.url) {
                    FetchOutcome::Error {
                        message: "fake boom".into(),
                    }
                } else {
                    FetchOutcome::Ok {
                        http_status: 200,
                        bytes: job.url.len() as u64,
                        text: format!("BODY of {} ({})", job.id, job.url),
                    }
                }
            })
        }
    }

    fn pipe(
        f: FakeFetcher,
        workers: usize,
        ring_cap: usize,
    ) -> Arc<Pipeline<FakeFetcher>> {
        Pipeline::new(
            PipelineConfig {
                workers,
                ring_cap,
                preview_chars: 200,
                job_id_seed: 0,
            },
            f,
            None,
            None,
        )
    }

    fn urls(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[tokio::test]
    async fn out_of_order_arrival() {
        // Three workers, three jobs with 300/100/200 ms delays.
        // Enqueue order a,b,c → arrival order must be b,c,a.
        // (Drain like a real orchestrator: poll repeatedly; each poll only
        // sees what is buffered when its first item lands.)
        let f = FakeFetcher::new()
            .with("a", 300)
            .with("b", 100)
            .with("c", 200);
        let p = pipe(f, 3, 32);
        p.enqueue(urls(&["a", "b", "c"]), None).await;
        let mut got: Vec<String> = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(3);
        while got.len() < 3 && Instant::now() < deadline {
            let rep = p.poll(10, 500).await;
            got.extend(rep.items.into_iter().map(|i| i.url));
        }
        assert_eq!(got, vec!["b".to_string(), "c".to_string(), "a".to_string()], "arrival order");
        let (queued, running, buffered, completed) = p.snapshot_counters();
        assert_eq!(completed, 3);
        assert_eq!(queued + running + buffered, 0);
    }

    #[tokio::test]
    async fn ring_backpressure_parks_producers() {
        // Ring cap 2, two workers, five 50ms jobs, no polling.
        // After all sleeps elapse: 2 items buffered, 2 workers parked on
        // send().await, 1 job still in the backlog.
        let f = FakeFetcher::new()
            .with("j1", 50)
            .with("j2", 50)
            .with("j3", 50)
            .with("j4", 50)
            .with("j5", 50);
        let p = pipe(f, 2, 2);
        p.enqueue(urls(&["j1", "j2", "j3", "j4", "j5"]), None).await;
        tokio::time::sleep(Duration::from_millis(400)).await;
        let (queued, running, buffered, completed) = p.snapshot_counters();
        assert_eq!(buffered, 2, "ring holds exactly cap items");
        assert_eq!(running, 2, "both workers parked on full ring");
        assert_eq!(queued, 1, "one job waits in the backlog");
        assert_eq!(completed, 2);

        // Drain two → parked senders wake → next two flow.
        let rep = p.poll(10, 300).await;
        assert_eq!(rep.drained, 2);
        tokio::time::sleep(Duration::from_millis(300)).await;
        let rep2 = p.poll(10, 300).await;
        assert_eq!(rep2.drained + rep.drained, 4);
        tokio::time::sleep(Duration::from_millis(200)).await;
        let rep3 = p.poll(10, 300).await;
        assert_eq!(rep.drained + rep2.drained + rep3.drained, 5);
        assert_eq!(p.snapshot_counters().3, 5);
    }

    #[tokio::test]
    async fn cancel_stops_generation_and_respawns() {
        let f = FakeFetcher::new()
            .with("s1", 2000)
            .with("s2", 2000)
            .with("s3", 2000)
            .with("s4", 2000)
            .with("s5", 2000)
            .with("s6", 2000)
            .with("z", 50);
        let p = pipe(f, 2, 32);
        p.enqueue(urls(&["s1", "s2", "s3", "s4", "s5", "s6"]), None)
            .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let rep = p.cancel(Some("early exit".into())).await;
        assert_eq!(rep.cancelled_in_flight, 6, "2 running + 4 queued");
        assert_eq!(rep.flushed_from_ring, 0);
        assert_eq!(rep.backlog_dropped, 4);

        // Nothing left; a poll comes back empty.
        let poll = p.poll(10, 120).await;
        assert_eq!(poll.drained, 0);
        assert_eq!(poll.remaining_in_flight, 0);

        // Fresh generation: workers respawn, new job flows.
        p.enqueue(urls(&["z"]), None).await;
        let poll = p.poll(10, 800).await;
        assert_eq!(poll.drained, 1);
        assert_eq!(poll.items[0].url, "z");
    }

    #[tokio::test]
    async fn poll_timeout_returns_empty_when_idle() {
        let p = pipe(FakeFetcher::new(), 2, 8);
        let started = Instant::now();
        let rep = p.poll(10, 120).await;
        assert_eq!(rep.drained, 0);
        assert!(
            started.elapsed() >= Duration::from_millis(100),
            "poll should have waited ~120ms, waited {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn error_status_flows_through_ring() {
        let f = FakeFetcher::new().failing("bad");
        let p = pipe(f, 1, 8);
        p.enqueue(urls(&["bad"]), None).await;
        let rep = p.poll(10, 800).await;
        assert_eq!(rep.drained, 1);
        assert_eq!(rep.items[0].status, JobStatus::Error);
        assert!(rep.items[0].digest.contains("fake boom"));
    }

    // ---- push-model heartbeat (taskrunner tasks$ analogue) ----

    #[tokio::test]
    async fn heartbeats_push_started_and_finished() {
        // One job: the worker announces Started on claim and Finished on
        // publish; both ride out on the poll that drains the result.
        let f = FakeFetcher::new().with("a", 50);
        let p = pipe(f, 1, 8);
        p.enqueue(urls(&["a"]), None).await;
        let rep = p.poll(10, 800).await;
        assert_eq!(rep.drained, 1, "the result drained");

        let hb = &rep.heartbeats;
        let started: Vec<_> = hb.iter().filter(|h| h.event == HeartbeatEvent::Started).collect();
        let finished: Vec<_> = hb.iter().filter(|h| h.event == HeartbeatEvent::Finished).collect();
        assert_eq!(started.len(), 1, "one Started heartbeat");
        assert_eq!(finished.len(), 1, "one Finished heartbeat");

        assert_eq!(started[0].job_id, 0);
        assert_eq!(started[0].url, "a");
        assert_eq!(finished[0].status, Some(JobStatus::Ok));
        assert!(finished[0].elapsed_ms.is_some(), "Finished carries elapsed");

        // Ordering: Started precedes Finished.
        assert!(started[0].seq < finished[0].seq, "started seq < finished seq");

        // The pre-formatted printout.
        assert_eq!(started[0].text, "task#0 started a");
        assert!(
            finished[0].text.starts_with("task#0 finished a — ok "),
            "finished text: {}",
            finished[0].text
        );
    }

    #[tokio::test]
    async fn heartbeat_seq_monotonic_and_drained_once() {
        // Push directly (no fetch); seqs are monotonic and the poll drains
        // each heartbeat exactly once.
        let p = pipe(FakeFetcher::new(), 1, 8);
        for i in 0..3u64 {
            p.push_heartbeat(i as i64, &format!("u{i}"), HeartbeatEvent::Started, None, None)
                .await;
        }
        let rep = p.poll(10, 0).await;
        let seqs: Vec<u64> = rep.heartbeats.iter().map(|h| h.seq).collect();
        assert_eq!(seqs, vec![0, 1, 2], "monotonic seqs, in order");

        let rep2 = p.poll(10, 0).await;
        assert_eq!(rep2.heartbeats.len(), 0, "drained once — second poll is empty");
    }

    #[tokio::test]
    async fn heartbeat_cap_drops_oldest() {
        // Overfill the buffer: drop-oldest keeps the most recent HEARTBEAT_CAP,
        // while heartbeats_total counts everything emitted.
        let p = pipe(FakeFetcher::new(), 1, 8);
        let n = HEARTBEAT_CAP + 10;
        for i in 0..n {
            p.push_heartbeat(i as i64, &format!("u{i}"), HeartbeatEvent::Started, None, None)
                .await;
        }
        let rep = p.poll(10, 0).await;
        assert_eq!(rep.heartbeats.len(), HEARTBEAT_CAP, "capped");
        assert_eq!(rep.heartbeats[0].seq, 10, "the oldest 10 dropped");
        assert_eq!(rep.heartbeats.last().unwrap().seq, (n - 1) as u64);
        assert_eq!(
            p.heartbeats_total.load(Ordering::SeqCst),
            n as u64,
            "total counts all emitted, dropped included"
        );
    }

    #[tokio::test]
    async fn heartbeat_notify_channel_mirrors_pushes() {
        // The true-push notifier mirrors each heartbeat onto the channel as it
        // is pushed; the buffer still holds it, so the poll-field delivery is
        // untouched. (Forward-compatible emission — see set_notify_tx.)
        let (tx, mut rx) = mpsc::channel::<Heartbeat>(8);
        let p = pipe(FakeFetcher::new(), 1, 8);
        p.set_notify_tx(tx);
        p.push_heartbeat(7, "http://x/a", HeartbeatEvent::Started, None, None).await;
        p.push_heartbeat(7, "http://x/a", HeartbeatEvent::Finished, Some(JobStatus::Ok), Some(42))
            .await;

        let hb1 = rx.recv().await.unwrap();
        let hb2 = rx.recv().await.unwrap();
        assert_eq!(hb1.seq, 0);
        assert_eq!(hb2.seq, 1);
        assert_eq!(hb1.event, HeartbeatEvent::Started);
        assert_eq!(hb2.event, HeartbeatEvent::Finished);
        assert_eq!(hb2.status, Some(JobStatus::Ok));
        assert_eq!(hb2.elapsed_ms, Some(42));

        // The buffer still drains both — the poll-field path is intact.
        let rep = p.poll(10, 0).await;
        assert_eq!(rep.heartbeats.len(), 2, "the buffer still holds both");
    }
}