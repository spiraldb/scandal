//! Unified `Probe` access pattern (`scandal::probe::{sorted, random}`):
//! - **`sorted`** ([`SortedProbe`] / [`SemiJoin`]): Monotonic key-stream probing (`ZoneGallop` +
//!   `CompressedProbe`) supporting both [`MatchMode::Include`] (semi-join) and
//!   [`MatchMode::Exclude`] (anti-join complement).
//! - **`random`** ([`Probe`] / [`RandomProbe`]): Streaming / unsorted point-lookup waves (`_row_id`
//!   & composite keys), scan-resistant `S3FifoCache` pinning, and cluster-affinity [`ProbeRouter`].

pub mod random;
pub mod sorted;

pub use random::{
    CompositeKey, KeySchema, NodeId, PointProbeProgress, PointProbeState, PointProbeStats, Probe,
    ProbeBatch, ProbePartitioning, ProbeRouter, ProbeWave, RandomProbe, RoutedSubWave, RowAddress,
};
pub use sorted::{
    FileCursor, KeyEncode, KeyStream, MatchMode, ProbeKey, ProbeProgress, SemiJoin,
    SemiJoinOrderMode, SemiJoinState, SemiJoinStats, SortedChunkPlan, SortedFileState, SortedProbe,
    SortedProbeOrderMode, SortedProbeProgress, SortedProbeState, SortedProbeStats, ZoneSpanDecoder,
};
