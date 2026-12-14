//! Driver 3 (`Merge`): Sans-IO $K$-way LSM compaction / Merge-on-Read (`Merge`, `MergeProgress`, `MergeState`, `MergeStats`, `PayloadCombineMode`).

pub(crate) mod cluster;
pub(crate) mod combine;
pub mod driver;
pub mod key;
mod overlap;
mod page;
pub(crate) mod plan_io;
mod projection;
mod reads;
#[cfg(test)]
mod retention_tests;
pub(crate) mod slice_merger;
pub mod state;
#[cfg(test)]
mod streaming_tests;
mod winners;

pub use crate::kernel::{CompositeKeySpec, RowKey, RowKeyTable, RowKeyView, SortKeyColumn};
pub use driver::Merge;
pub use key::MergeKey;
pub use state::{MergeProgress, MergeState, MergeStats, PayloadCombineMode};

#[cfg(test)]
mod run_tests;
