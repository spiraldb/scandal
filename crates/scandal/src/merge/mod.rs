//! Driver 3 (`Merge`): Sans-IO $K$-way LSM compaction / Merge-on-Read (`Merge`, `MergeProgress`, `MergeState`, `MergeStats`, `CombineMode`).

pub(crate) mod cluster;
pub(crate) mod combine;
pub mod driver;
pub mod key;
pub(crate) mod plan_io;
pub(crate) mod slice_merger;
pub mod state;

pub use crate::kernel::{CompositeKeySpec, RowKey, RowKeyTable, RowKeyView, SortKeyColumn};
pub use driver::{Merge, RunZoneSpanDecoder};
pub use key::MergeKey;
pub use state::{CombineMode, MergeProgress, MergeState, MergeStats};

#[cfg(test)]
mod run_tests;
