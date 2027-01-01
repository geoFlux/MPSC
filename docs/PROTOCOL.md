# PROTOCOL.md — the wire contract

The stdio wire this server speaks: version negotiation across two eras, the
result envelope, the logLevel gate, request-scope cancel, and the MCP tasks
extension. `AGENTS.md` is the driving protocol (what to call, in which order);
this file is the contract underneath it (what the frames mean).

## Era model

Two eras share one server. A client that never sends `_meta` sees exactly the
server it saw yesterday; a 2026-07-28 client gets the full modern surface.

| Era | Versions | How you are on it |
|---|---|---|
| Legacy | `2024-10-07` … `2025-11-25` | no `_meta` on requests (the default) |
| Modern | `2026-07-28` | `_meta["io.modelcontextprotocol/protocolVersion"]` on requests |

Supported versions (advertised by `server/discover`, checked per request):

```text
2026-07-28  2025-11-25  2025-06-18  2025-03-26  2024-11-05  2024-10-07
```

### initialize

The requested top-level `protocolVersion` is **negotiated, not echoed**:
supported → echo it; unknown → fall back to the `2024-11-05` wire floor. The
result carries `resultType: "complete"` and the `tasks` extension descriptor
when applicable.

### Per-request version check

Every request (initialize included) is checked for
`_meta["io.modelcontextprotocol/protocolVersion"]` before dispatch:

- **Unknown version** → error `-32022` *before* the method runs:

  ```json
  {"code": -32022, "message": "Unsupported protocol version",
   "data": {"supported": ["2026-07-28", "..."], "requested": "1999-01-01"}}
  ```

- **Version ≥ `2026-07-28`** → `modern_seen` flips on for the session: the
  logLevel gate (§4) starts governing notification frames.

## Result envelope

- Every result carries `resultType`. Normal results: `"complete"`.
  Task-producing calls: `"task"` plus a nested `task` handle object, emitted
  **alongside the intact `content[]`** — both families on the wire, so a 2025
  client that ignores `resultType` and reads `content[]` is unharmed.
- `tools/list` and `server/discover` carry `ttlMs: 0` and
  `cacheScope: "private"` on **both** legs: the tool list is cheap to refetch
  and never shared across clients.
- A strict modern client's codec rejects `resultType` outside
  `{complete, input_required}` — the `"task"` value is this server's
  proposal-side signal, which is exactly why the handle must also ride in
  `content[]`.

### server/discover

The cold-start probe — one call that answers "what era, what capabilities":

```json
{"supportedVersions": ["2026-07-28", "2025-11-25", "..."],
 "capabilities": {"tools": {}, "tasks": {}},
 "serverInfo": {"name": "mpsc-mcp", "version": "0.3.0"},
 "ttlMs": 0, "cacheScope": "private", "resultType": "complete"}
```

## The logLevel gate (SEP-2577)

Heartbeats have two deliveries, and only one is gated:

- **Poll-field (`heartbeats` in every poll report)** — never gated. This is
  the delivery that works with every client, today.
- **`notifications/message` frames on stdout** — the true push path. Emitted
  iff the session is on the **legacy leg** (`!modern_seen`) or the client has
  **declared a log level** (`_meta["io.modelcontextprotocol/logLevel"]`
  present on any request). A modern client that has not declared a log level
  gets silence: no frames it never asked for.

`modern_seen` is set by the first `_meta` request version ≥ `2026-07-28`;
string comparison against the era boundary.

## Request-scope cancel (§4.5)

A `notifications/cancelled` frame with **no `requestId`** (or one naming a
waiting poll) is fast-pathed by the reader task: the id is stored as
`cancelled_request_id` and a Notify fires before the pipeline lock is taken
(enable-before-lock discipline). The poll family then selects on it and
returns with `cancelled: true` instead of blocking out the full `wait_ms`.

This is how an orchestrator aborts a *poll* without aborting the *queue*:
the generations keep running; only the wait ends. (Queue-level cancel is the
`cancel_queue` tool.)

## Tasks

One task per **generation** — the unit of work an `enqueue_downloads`
(respawn after cancel) creates. Tasks ride the extensions leg: the client
declares capability and the server answers with handles.

### Capability detection

A request opts in when `_meta` carries either:

```text
_meta["io.modelcontextprotocol/clientCapabilities"].tasks   (object, any shape)
_meta["io.modelcontextprotocol/clientCapabilities"].extensions["io.modelcontextprotocol/tasks"]
```

Detection is per-request: the first tasks-capable enqueue mints the task;
later enqueues in the same generation reuse it.

**Handshake latch.** A 2026-07-28 client (e.g. Strata 0.2.49's
`negotiateMcpConnection`) declares tasks **once** — top-level `extensions`
or `capabilities.tasks` in the `initialize` / `server/discover` params —
and never repeats it; later requests ride only `_meta.progressToken`. The
server latches such a declaration (`client_tasks_seen`) in both handshake
arms, so the latch alone is enough to mint task handles on every enqueue of
the connection. `server/discover` also answers with tasks on the result's
top-level `extensions` (`{"io.modelcontextprotocol/tasks": {}}`), because
that is where 2026 clients probe first.

### Lifecycle

A monitor task ticks every **250 ms** and maps generation state → task status:

| Generation state | Task status |
|---|---|
| running | `working` |
| paused (tripwire / manual) | `input_required` |
| failed (fail_fast / generator stop) | `failed` |
| cancelled | `cancelled` |
| otherwise `in_flight == 0 && drain_done` | `completed` |

**Completion is work-done, not ring-empty.** `queued + running == 0` and the
drain finished — an orchestrator that never polls still converges, and
unread items in the ring do not hold the task open.

- Paused takes precedence over in-flight counters: a tripwire pause maps to
  `input_required` even while fetches are still winding down.
- The status message bridges heartbeats: `working — {q} queued, {r}
  running · task#N started <url>`, `input_required — tripwire: 3 errors ≥ 2 —
  awaiting resume or cancel`, `completed — drained — 12 completed, 0
  errors`.
- The store persists on every status change and once at terminal; the result
  is written **exactly once** at terminal.

### Result shape

`tasks/result` returns `structuredContent` built from the terminal counters
(all 8 fields: `queued, running, buffered, completed, cancelled, errors,
heartbeats_total, live_workers`):

```json
{"status": "completed", "note": "drained", "counters": {"completed": 12, "...": 0}}
```

Failed tasks wrap the same counters in the error envelope:

```json
{"status": "failed",
 "error": {"code": -32603, "message": "failed — fail_fast policy or generator stop",
           "data": {"completed": 3, "errors": 1, "..." : 0}}}
```

### Methods

| Method | Behaviour |
|---|---|
| `tasks/get {taskId}` | handle: `{taskId, status, ttl, createdAt, lastUpdatedAt, pollInterval, statusMessage}` |
| `tasks/list` | all task handles |
| `tasks/result {taskId}` | structuredContent above; `-32602` before terminal |
| `tasks/cancel {taskId}` | cancels the generation; `-32602 "already {status}"` if terminal |
| `tasks/update` | **proposal-only superset** (resume/cancel steering) — not in the SDK bundle; documented here, not assumed by clients |

TTL is 24 h (`86_400_000` ms); `pollInterval` advises 1 s; the monitor ticks
at 250 ms, so tests and clients should allow ~400–600 ms of settle after a
terminal state before asserting.

### Restart

Tasks live in SQLite. A task row left non-terminal at boot is marked
`failed` with `"interrupted: server restarted"` — the generation died with
the process, and the row says so instead of lying `working` forever.

## Error catalog

| Code | Meaning |
|---|---|
| `-32022` | unsupported `_meta` protocol version; `data.{supported, requested}` |
| `-32601` | method not found |
| `-32700` | parse error (stdout framing corrupted) |
| `-32602` | tasks method: unknown `taskId`, non-terminal `tasks/result`, or cancel on a terminal task |
| `-32603` | `tasks/result` error envelope (failed generation); tool-level internal errors |

Tool-level errors ride `isError: true` with a text message (`no payload for
job_id {n}`, `-32602` for tasks-method misuse, etc.) rather than protocol
errors, keeping the legacy leg's contract intact.