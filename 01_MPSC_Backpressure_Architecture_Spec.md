# Decoupled MPSC Backpressure Pipeline for Local LLM Chat Agents

> **Software Architecture & Systems Engineering Design Specification (v3 — Rust)**  
> **Target Host:** Strata Desktop Application (Local Chat Runtime)  
> **Integration Layer:** Model Context Protocol (MCP) Local Server (Rust / Tokio)  
> **Transport:** JSON-RPC 2.0 over `stdio` (newline-delimited)  
> **Date:** December 27, 2026  

---

## 1. Problem Statement & Architectural Motivation

Large Language Models (LLMs) are stateless mathematical functions that predict the next token from text currently present in their context window. Consequently, an LLM cannot execute background work or advance token generation while waiting on external I/O.

### 1.1 Execution Blocking Across Inference Stages
* **Tool Calls & External Fetches:** When an agent emits a tool call, token generation halts immediately at a stop token. The host application executes the HTTP fetch or file download while the GPU sits idle, resuming prefill and generation only after the tool payload returns.
* **Model Weight Loading (Cold Start):** Standard local runtimes (`llama.cpp`, Ollama, LM Studio) block until model weights (e.g., `.gguf`) finish loading into RAM/VRAM, whereas specialized streaming loaders overlap layer-by-layer I/O with compute.
* **Frontend Attachment Parsing:** Chat clients download and parse user-attached files or pasted URLs synchronously before dispatching the initial prompt to the inference engine.

### 1.2 Why Native Parallel Tool Calling Is Insufficient
While modern models support emitting multiple tool calls in a single assistant turn, native parallel tool calling imposes a **synchronous barrier**:
* **Tail-Latency Bottleneck:** Standard chat protocols require every `tool_call_id` in a batch to resolve with a matching `tool_response` before the model can execute its next forward pass. One slow server stalls all *N* parallel branches.
* **Unbounded Fan-Out Risk:** Issuing 1,000 concurrent tool calls directly from the model exhausts network sockets, saturates local VRAM with concurrent KV caches, and overflows the context window upon return.

---

## 2. Target Architecture: MPSC Ring Buffer & Backpressure Pool

To eliminate synchronous batch barriers while keeping local hardware saturated, queue management is decoupled from the LLM's turn loop and encapsulated inside a standalone local **Rust MCP Server binary**. The system implements a Multi-Producer, Single-Consumer (MPSC) bounded ring-buffer pattern (inspired by the LMAX Disruptor) paired with a bounded Tokio worker pool.

```text
[1,000 URLs Backlog]
       │
       ▼  (Bounded Semaphore: Concurrency = K, e.g., 10)
┌──────────────────────────────────────────────────────────┐
│  PRODUCERS: Tokio Download & Sub-Agent Summarizer Pool   │
│  • Workers acquire permit & pull next URL on completion  │
│  • Optional local worker slot summarizes raw payload     │
└──────┬─────────────────────┬─────────────────────┬───────┘
       │ (mpsc::Sender)      │ (mpsc::Sender)      │ (mpsc::Sender)
       ▼                     ▼                     ▼
┌──────────────────────────────────────────────────────────┐
│  MPSC BOUNDED RING BUFFER (Capacity M, Backpressure)     │
│  • Stores out-of-order results tagged with job_id & URL  │
│  • Async send().await parks producers when ring is full  │
└────────────────────────────┬─────────────────────────────┘
                             │ (Single Reader: try_recv Drain)
                             ▼
┌──────────────────────────────────────────────────────────┐
│  MCP stdio TRANSPORT (JSON-RPC 2.0 over stdin/stdout)    │
└────────────────────────────┬─────────────────────────────┘
                             │ (Synchronous Turn Boundary)
                             ▼
┌──────────────────────────────────────────────────────────┐
│  CONSUMER: Strata Desktop Chat Model (Orchestrator LLM)  │
└──────────────────────────────────────────────────────────┘
```

### 2.1 Component Responsibilities
* **Bounded Producer Pool (Writers):** A fixed pool of *K* Tokio tasks gated by `Arc<tokio::sync::Semaphore>` (e.g., 10 permits) pulls jobs from the pending backlog. As soon as Worker #3 finishes downloading URL #3, it writes the result to the ring buffer and immediately claims URL #11. Fast jobs never wait on slow ones.
* **Optional Worker-Level Summarization:** To maximize GPU throughput and prevent raw HTML from bloating the orchestrator's context, each producer can pass downloaded text to a lightweight worker model or a dedicated parallel slot on a local inference server (`llama.cpp` server with `--parallel` or vLLM) before publishing to the buffer.
* **MPSC Ring Buffer & Backpressure Barrier:** A fixed-capacity bounded channel (`tokio::sync::mpsc::channel(M)`, capacity *M* = 32) decouples producer speed from consumer speed. Each slot records `JobResult { job_id, url, status, summary }`. If network downloads outpace LLM consumption, `tx.send(result).await` parks producers until the reader advances its cursor, preventing unbounded RAM growth.
* **Single-Reader Consumer (Chat Orchestrator):** Because Strata's desktop chat runtime enforces a synchronous turn boundary per tool call, the orchestrator LLM acts as the single reader by invoking a non-blocking drain tool in micro-batches.

---

## 3. MCP Server Interface Specification for Strata Desktop

Expose three fine-grained JSON-RPC tools over `stdio` (newline-delimited JSON-RPC 2.0) so Strata can launch the binary as a child process and invoke tools without port conflicts.

| MCP Tool Name | Input Parameters | Behavior & Return Contract |
| :--- | :--- | :--- |
| `enqueue_downloads` | `urls: Vec<String>`<br>`task_prompt: Option<String>` | Spawns Tokio producer tasks for all URLs, returns immediately (`{"queued": 1000, "status": "running"}`) without blocking the chat turn. |
| `poll_completed` | `max_items: usize` (default `10`)<br>`wait_ms: u64` (default `500`) | Advances the single-reader cursor on the MPSC buffer, draining up to `max_items` completed entries in arrival (out-of-order) sequence. Returns drained items plus `remaining_in_flight` count. |
| `cancel_queue` | `reason: Option<String>` | Triggers a `CancellationToken` across all active Tokio workers, flushes unread ring-buffer slots, and frees local GPU/network resources immediately. |

### 3.1 Orchestrator Control Loop (Early-Exit Steering)
1. User asks the chat model to find specific information across 1,000 URLs.
2. Model invokes `enqueue_downloads(urls)` and receives immediate confirmation.
3. Model enters a polling loop, calling `poll_completed(max_items=10)`.
4. As early batches arrive out of order (e.g., items #14, #2, #89), the model inspects them across turns. If item #14 contains the target answer, the model calls `cancel_queue()` and answers the user immediately—avoiding the latency and compute cost of the remaining 986 jobs.

---

## 4. Engineering Constraints & Local Hardware Mitigations

> **Constraint 1 — Turn-Boundary Granularity & `stdout` Hygiene:**  
> An LLM cannot ingest ring-buffer entries mid-sentence without halting token generation and re-running prefill. In addition, on a `stdio` MCP transport, **all diagnostic logs must go to `stderr`** (never `stdout`) so JSON-RPC framing on `stdout` is never corrupted.

> **Constraint 2 — Context Window & KV Cache Protection:**  
> Every `poll_completed` response appends tokens to the active chat history, degrading prompt-processing speed (`PP t/s`).
> * **Offload Full Payloads to Disk/SQLite:** Write full text or verbose summaries to local SQLite (e.g., `rusqlite`/`sqlx`), returning only compact digests (100–200 tokens) through the ring buffer.
> * **Avoid Intra-GPU Contention:** Cap worker summarization concurrency (e.g., 2–4 parallel slots) if sharing VRAM with the interactive chat model.

---

## 5. Summary of Architectural Trade-Offs

| Dimension | Native Parallel Tool Calling | MCP MPSC Ring-Buffer Pipeline |
| :--- | :--- | :--- |
| **Completion Ordering** | Synchronous barrier; waits for slowest call in batch. | Asynchronous out-of-order arrival; fast jobs surface immediately. |
| **Concurrency Control** | Dictated by LLM output token count; risks socket/VRAM spikes. | Strictly bounded via Tokio semaphore pool and channel backpressure. |
| **Early Termination** | Impossible mid-batch; all issued calls must finish first. | Supported via micro-batch polling and `cancel_queue()`. |
| **Implementation Effort** | Zero custom infrastructure; relies on host chat loop. | Single compilable Rust MCP binary over `stdio` + polling prompt. |

---

*See `02_Rust_MCP_Implementation_Guide.md` for the complete `Cargo.toml`, pipeline core, and JSON-RPC `stdio` server implementation.*
