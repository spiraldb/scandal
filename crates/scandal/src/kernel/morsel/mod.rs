//! Partition surviving runs using a layout's legal page cuts or sliceable chunks.

mod adaptive;
mod chunks;
mod nested;
mod pages;
#[cfg(test)]
mod tests;
mod windows;

pub(crate) use adaptive::AdaptiveWindow;
pub use chunks::{ChunkSplits, DEFAULT_MIN_MORSEL_ROWS, Expansion};
pub use pages::{PageColumn, PageCost, PageMorsels, PageTarget};

/// Concurrency assumed by standalone builders without an execution binding.
pub const DEFAULT_WORKERS: usize = 16;

/// Standalone target for sliceable chunks.
pub const DEFAULT_CHUNK_ROWS: u64 = 16_384;
/// Optional cap for natural chunk windows.
pub const DEFAULT_MAX_MORSEL_ROWS: u64 = 100_000;
