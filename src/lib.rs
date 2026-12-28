//! mpsc-mcp library surface.
//!
//! The modules were historically private to the binary. Split out (SQLite
//! lesson: the harness lives in the repo — in-process testability, cf.
//! strata-mpsc-mcp's lib/bin split) so `tests/` can drive `Pipeline`,
//! `Store`, and the fetcher stack directly instead of shelling out to the
//! binary for everything. `main.rs` is the stdio transport only.

#[macro_export]
macro_rules! logln {
    ($($arg:tt)*) => {{
        use std::time::{SystemTime, UNIX_EPOCH};
        let ms = SystemTime::now().duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis()).unwrap_or(0);
        eprintln!("[{ms}] {}", format_args!($($arg)*));
    }};
}

pub mod fetch;
pub mod pipeline;
pub mod store;
pub mod tree;