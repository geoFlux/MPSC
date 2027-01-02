//! mpsc-mcp library surface.
//!
//! The modules were historically private to the binary. Split out (SQLite
//! lesson: the harness lives in the repo — in-process testability, cf.
//! strata-mpsc-mcp's lib/bin split) so `tests/` can drive `Pipeline`,
//! `Store`, and the fetcher stack directly instead of shelling out to the
//! binary for everything. `main.rs` is the stdio transport only.

/// Pipeline diagnostics, routed through `tracing` (steal #1). The binary
/// installs a stderr subscriber with an env filter (`RUST_LOG`), so logs keep
/// the stdout/protocol split and gain level + target + timestamp. In-process
/// tests install no subscriber, so `logln!` is a silent no-op there.
#[macro_export]
macro_rules! logln {
    ($($arg:tt)*) => { ::tracing::info!($($arg)*) };
}

pub mod fetch;
pub mod job;
pub mod pipeline;
pub mod store;
pub mod tasks;
pub mod tree;
pub mod wire;