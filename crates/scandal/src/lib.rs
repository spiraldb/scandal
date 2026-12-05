//! `scandal` — Shared-core, sans-IO columnar access engine (`Scan` / `Probe` / `Merge`).

pub mod budget;
pub mod compile;
pub mod host;
pub mod io;
pub mod kernel;
#[cfg(feature = "merge")]
pub mod merge;
pub mod morsel;
pub mod plan;
#[cfg(feature = "probe")]
pub mod probe;
pub mod runtime;
pub mod scan;
/// Backwards-compatible sorted probe module alias (`scandal::probe::sorted`).
#[cfg(feature = "probe")]
pub mod semi_join {
    pub use crate::probe::sorted::*;
}
pub mod split;
pub mod sync;

pub use budget::{
    CacheTier, HostMemoryAccountant, PinnedKind, S3FifoCache, S3FifoStats, SegmentBudget,
    SegmentCache,
};
pub use io::{
    ByteRead, Completion, DeviceId, IoIntent, IoLimits, IoRequest, IoRequestId, IoScheduler,
    IoScope, IoSession, MemoryPlacement, ObjectId, ObjectIdentity, ObjectSpec, PhysicalRead,
    PhysicalReadId, Priority, ReadBatch, ReadResult, ReadTarget,
};
pub use kernel::{
    CoalesceCandidate, CoalesceConfig, CoalescedRead, Coalescer, CompressedProbe, ConjunctEvidence,
    Cursor, DynamicFilter, Evidence, FilterSnapshot, KeyEncode, KeyRun, KeyRunEncoder, LoserTree,
    MergeOutput, MergePolicy, NullsOrder, ProbeKey, RowSet, SortDirection, SortOrder, ZoneGallop,
    ZoneKeySpan,
};
#[cfg(feature = "merge")]
pub use merge::{Merge, MergeProgress, MergeState};
pub use morsel::{
    CanonicalSlots, ChunkPlanner, ColumnCache, ConjunctEwmaTable, DictHistogram, DictShortCircuit,
    FirstLastAccumulator, GroupByKeyNormalizer, ListPack, ListReadState, ListRegime,
    MinMaxAccumulator, MorselRunner, MorselState, SumAccumulator, SumResult,
};
pub use plan::dict::DictPushdown;
pub use plan::indexed::IndexedSplit;
pub use plan::traits::{
    Accumulator, AccumulatorRef, AggRequest, AggregateArgs, AggregateDTypes, AggregateEmptyOptions,
    AggregateFn, AggregateFnId, AggregateFnRef, AggregateFnSatisfaction, AggregateFnVTable,
    AggregateFnVTableExt, ArrayExprExt, Between, BetweenOptions, BoundExpression, ColMask,
    ConjunctSatisfaction, DeleteSource, DynAccumulator, DynamicExprUpdates, DynamicExpression,
    DynamicExpressionOptions, DynamicExpressionSource, Emit, EvalCx, EvidenceCost, EvidenceSource,
    Expression, Field, FieldId, FieldMask, FieldMaskOps, FieldName, FieldPath, FieldPathSet,
    FieldTable, IndexEvidence, IoCx, KeySlice, Lambda, LazyNode, LeafNode, NestedNode,
    NumericalAggregateOpts, ReadBuffers, ScalarFnExprExt, SeekGranularity, ShareId, SlotId,
    StrictComparison, ZoneBounds, ZoneMask,
};
pub use plan::{Chunking, ConstantEvidenceSource, Plan};
#[cfg(feature = "probe")]
pub use probe::{
    CompositeKey, FileCursor, KeySchema, KeyStream, MatchMode, NodeId, PointProbeProgress,
    PointProbeState, PointProbeStats, Probe, ProbeBatch, ProbePartitioning, ProbeProgress,
    ProbeRouter, ProbeWave, RandomProbe, RowAddress, SemiJoin, SemiJoinOrderMode, SemiJoinState,
    SemiJoinStats, SortedProbe, SortedProbeOrderMode, SortedProbeProgress, SortedProbeState,
    SortedProbeStats,
};
pub use runtime::{RuntimeIoGuard, RuntimeIoRouter, ScandalRuntime, ScandalRuntimeBuilder};
pub use scan::{
    Frontier, FrontierWork, Lease, OrderMode, Progress, Scan, Scout, Worker, WorkerStats,
};
pub use split::{Split, SplitProgress, SplitState, Splitter};
pub use sync::{FlightTable, OrderBuffer, RowLimit, SpanGuard, Waiter};
