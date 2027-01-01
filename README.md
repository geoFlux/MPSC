# MPSC
### *Coming soon*
## Overview

- Disruptor-Style MPSC Ring Buffer: Decouples task ingestion from execution over non-blocking tokio stdin/stdout JSON-RPC framing.
- Bounded Worker-Pool Backpressure: Caps concurrent execution (e.g., 10 active workers across 1,000 queued slots) to prevent resource exhaustion during large fan-outs.
- Out-of-Order Completion Streaming: Yields results immediately as workers finish rather than stalling on slow stragglers (eliminating head-of-line blocking).
- Explicit Early-Exit Cancellation (cancel_queue): Lets the model abort remaining in-flight and queued jobs the moment a sufficient answer lands.
- Persistent SQLite State & Hierarchical Jobs: Tracks parent-child task trees and job status across turns without bloating the LLM context window.

## Architecture
[MPSC Architecture](./01_MPSC_Backpressure_Architecture_Spec.md)

[MPSC-MCP implementation guide](./02_Rust_MCP_Implementation_Guide.md)
