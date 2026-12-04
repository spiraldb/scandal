//! `scandal` — Shared-core, sans-IO columnar access engine.

pub mod budget;
pub mod compile;
pub mod formats;
pub mod host;
pub mod io;
pub mod kernel;
#[cfg(feature = "merge")]
pub mod merge;
pub mod morsel;
pub mod plan;
#[cfg(feature = "probe")]
pub mod probe;
pub mod scan;
#[cfg(feature = "semi-join")]
pub mod semi_join;
pub mod split;
pub mod sync;

pub use budget::{CacheTier, PinnedKind, S3FifoCache, S3FifoStats, SegmentBudget, SegmentCache};
pub use io::{
    ByteRead, Completion, IoIntent, IoLimits, IoRequest, IoRequestId, IoScheduler, IoScope,
    IoSession, ObjectId, ObjectIdentity, ObjectSpec, PhysicalRead, PhysicalReadId, Priority,
    ReadBatch, ReadResult, ReadTarget,
};
pub use kernel::{
    CoalesceCandidate, CoalesceConfig, CoalescedRead, Coalescer, CompressedProbe, ConjunctEvidence,
    Cursor, DynamicFilter, Evidence, FilterSnapshot, KeyRun, KeyRunEncoder, LoserTree, MergeOutput,
    MergePolicy, NullsOrder, RowSet, SortDirection, SortOrder, ZoneGallop, ZoneKeySpan,
};
#[cfg(feature = "merge")]
pub use merge::{Merge, MergeProgress, MergeState};
pub use morsel::{
    CanonicalSlots, ChunkPlanner, ColumnCache, ConjunctEwmaTable, DictHistogram, DictShortCircuit,
    FirstLastAccumulator, GroupByKeyNormalizer, ListPack, ListReadState, ListRegime,
    MinMaxAccumulator, MorselRunner, MorselState, SumAccumulator, SumResult,
};
pub use plan::dict::DictPushdown;
pub use plan::traits::{
    AggOp, AggSpec, ColMask, DeleteSource, EvalCx, FieldId, FieldTable, IoCx, KeySlice, LazyNode,
    LeafNode, NestedNode, ReadBuffers, SeekGranularity, ShareId, StatExpr, StatOp, Summary,
    SummaryQuery, ZoneBounds, ZoneMask, ZoneSource,
};
pub use plan::zoned::ZonedSplit;
pub use plan::{Chunking, Plan, RowSpace};
#[cfg(feature = "probe")]
pub use probe::{
    CompositeKey, KeySchema, NodeId, PointProbeProgress, PointProbeState, PointProbeStats, Probe,
    ProbeBatch, ProbePartitioning, ProbeRouter, ProbeWave, RowAddress,
};
pub use scan::{
    Frontier, FrontierWork, Lease, OrderMode, Progress, Scan, Scout, Worker, WorkerStats,
};
#[cfg(feature = "semi-join")]
pub use semi_join::{FileCursor, KeyStream, ProbeProgress, SemiJoin, SemiJoinState};
pub use split::{Split, SplitProgress, SplitState, Splitter};
pub use sync::{FlightTable, OrderBuffer, RowLimit, SpanGuard, Waiter};
