//! Host-facing probe APIs are grouped in [crate::operator::probe].
//! - **`sorted`** ([`SortedProbe`]): Monotonic key-stream probing (`ZoneGallop` +
//!   `CompressedProbe`) supporting both [`MatchMode::Include`] (semi-join) and
//!   [`MatchMode::Exclude`] (anti-join complement).
//! - **`random`** ([`RandomProbe`]): Streaming / unsorted point-lookup waves (`_row_id`
//!   & composite keys), scan-resistant `S3FifoCache` pinning.

mod cache;
mod projection;
pub mod random;
mod reads;
mod search;
pub mod sorted;
#[cfg(test)]
mod tests;

pub use cache::ProbeCache;
pub use random::{
    CompositeKey, KeySchema, RandomProbe, RandomProbeBatch, RandomProbeProgress, RandomProbeState,
    RandomProbeStats, RandomProbeWave, RowAddress,
};
pub use sorted::{
    FileCursor, KeyEncode, KeyStream, MatchMode, ProbeKey, SortedChunkPlan, SortedFileState,
    SortedProbe, SortedProbeOrderMode, SortedProbeProgress, SortedProbeState, SortedProbeStats,
};
