//! Unified `Probe` access pattern (`scandal::probe::{sorted, random}`):
//! - **`sorted`** ([`SortedProbe`] / [`SemiJoin`]): Monotonic key-stream probing (`ZoneGallop` +
//!   `CompressedProbe`) supporting both [`MatchMode::Include`] (semi-join) and
//!   [`MatchMode::Exclude`] (anti-join complement).
//! - **`random`** ([`Probe`] / [`RandomProbe`]): Streaming / unsorted point-lookup waves (`_row_id`
//!   & composite keys), scan-resistant `S3FifoCache` pinning, and cluster-affinity [`ProbeRouter`].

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
    CompositeKey, KeySchema, PointProbeProgress, PointProbeState, PointProbeStats, Probe,
    ProbeBatch, ProbeWave, RandomProbe, RowAddress,
};
pub use sorted::{
    FileCursor, KeyEncode, KeyStream, MatchMode, ProbeKey, ProbeProgress, SemiJoin,
    SemiJoinOrderMode, SemiJoinState, SemiJoinStats, SortedChunkPlan, SortedFileState, SortedProbe,
    SortedProbeOrderMode, SortedProbeProgress, SortedProbeState, SortedProbeStats,
};
