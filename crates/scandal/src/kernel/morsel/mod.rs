//! Adaptive morsel windowing and concurrency constants for core scan scheduling.

mod adaptive;
mod pages;
pub use pages::{PageColumn, PageCost, PageMorsels, PageTarget};

pub(crate) use adaptive::{AdaptiveWindow, projection_parallelism, projection_windows};

/// Default alignment for synthetic cuts.
pub const DEFAULT_MIN_MORSEL_ROWS: u64 = 8_192;

/// Concurrency assumed by standalone builders without an execution binding.
pub const DEFAULT_WORKERS: usize = 16;
