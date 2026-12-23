// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! `scandal` — Sans-IO columnar scan engine core for Vortex v3.
//!
//! Pure sans-IO scheduling, range coalescing, segment memory budgeting, monotone 3-valued
//! evidence pruning, and morsel-driven execution built directly on Vortex v3's
//! [`BoundExpression`], [`ScalarFnExprExt`], [`AggregateFnRef`], [`FieldMask`], and
//! [`BufferHandle`](vortex_array::buffer::BufferHandle).
//!
//! Hosts choose concrete [operator] APIs for scans, random and sorted
//! probes, and merges. Each host owns its wrappers and scheduling.
//!
//! An engine supplies a root [Plan], an [operator::scan::ScanRequest] and host resources to
//! [operator::scan::Scan::builder_with_scheduler]. Binding validates the original physical
//! domain before a worker can discover, compact or publish any rows.
//! [Plan::prepare] accepts the same request for reusable metadata. Each
//! [operator::scan::PreparedScan::start] allocates a fresh execution over the shared root.

#![allow(
    clippy::absolute_paths,
    clippy::cast_possible_truncation,
    clippy::clone_on_ref_ptr,
    clippy::cognitive_complexity,
    clippy::if_then_some_else_none,
    clippy::inline_always,
    clippy::manual_assert,
    clippy::manual_is_variant_and,
    clippy::many_single_char_names,
    clippy::or_fun_call,
    clippy::redundant_clone,
    clippy::ref_option,
    clippy::same_name_method,
    clippy::unwrap_in_result,
    clippy::use_debug,
    let_underscore_drop,
    unused_qualifications
)]
#![cfg_attr(
    test,
    allow(
        clippy::expect_used,
        clippy::manual_is_multiple_of,
        clippy::mem_forget,
        clippy::new_ret_no_self,
        clippy::panic,
        clippy::tests_outside_test_module,
        clippy::type_complexity,
        clippy::unnecessary_fallible_conversions,
        clippy::unwrap_used,
        clippy::useless_conversion
    )
)]

pub mod budget;
pub mod cache;
pub mod compile;
pub mod expr;
pub mod format;
pub mod host;
pub mod io;
pub mod kernel;
#[cfg(feature = "merge")]
mod merge;
pub mod morsel;
pub mod operator;
pub mod plan;
#[cfg(feature = "probe")]
mod probe;
mod scan;
pub mod session;
pub mod split;
pub mod sync;

pub use budget::{
    CacheTier, HostMemoryAccountant, PinnedKind, S3FifoCache, S3FifoStats, SegmentBudget,
};
#[cfg(feature = "tokio")]
pub use cache::CacheWriterGuard;
pub use cache::{
    AlwaysStorePolicy, CacheKey, CacheLookupCandidate, CacheNamespace, CachePolicy,
    CacheStoreCandidate, CacheWriteDriver, CacheWriteJob, CacheWritePayload, CacheWriteSink,
    CanonicalFingerprint, CostBenefitPolicy, KvCache, KvCacheStats, KvCacheStatsSnapshot,
    MemoryKvCache, NullKvCache, PlanCacheIdentity, ReadOnlyPolicy, ScanKvCache, SecondHitPolicy,
    StoreDecision, decode_aggregate_partials, decode_array, decode_row_set,
    encode_aggregate_partials, encode_array, encode_row_set,
};
pub use io::{
    ByteRead, DeviceId, DispatchPriority, FetchPriority, IoIntent, IoLimits, IoRequest,
    IoRequestId, IoResponse, IoScheduler, IoScope, IoSession, MemoryPlacement, ObjectId,
    ObjectIdentity, ObjectRevision, ObjectSpec, ObjectValidators, PhysicalRead, PhysicalReadId,
    PhysicalReadResult, ReadBatch, ReadHint, ReadTarget,
};
pub use kernel::{
    CoalesceConfig, CompressedProbe, Cursor, DuplicateKeyPolicy, KeyEncode, KeyMergeResult, KeyRun,
    KeyRunEncoder, LateMatCostGate, LateMatDecision, LateMaterializationMode, LoserTree,
    NullsOrder, ObjectLatencyProfile, ProbeKey, RowSet, SortDirection, SortOrder, ZoneGallop,
    ZoneKeySpan,
};
#[cfg(any(feature = "probe", feature = "merge"))]
pub use kernel::{CompositeKeySpec, RowKey, RowKeyTable, RowKeyView, SortKeyColumn};
pub use morsel::{CanonicalSlots, ColumnCache, ConjunctEwmaTable};
pub use plan::traits::{
    Accumulator, AccumulatorRef, AggRequest, AggregateArgs, AggregateDTypes, AggregateEmptyOptions,
    AggregateFn, AggregateFnId, AggregateFnRef, AggregateFnSatisfaction, AggregateFnVTable,
    AggregateFnVTableExt, ArrayExprExt, AsyncLeafNode, Between, BetweenOptions, BoundExpression,
    BoundFieldExt, ColumnSelection, ConjunctSatisfaction, DecodeContext, DeleteSource,
    DynAccumulator, DynamicExprUpdates, DynamicExpression, DynamicExpressionOptions,
    DynamicExpressionSource, Emit, EvidenceCost, Expression, Field, FieldMask, FieldMaskExt,
    FieldName, FieldOrdinal, FieldPath, FieldPathSet, FieldSource, IndexEvidence, IoContext,
    KeySlice, Lambda, LazyNode, LeafNode, LowerBound, NumericalAggregateOpts, PartitionRowIndex,
    PartitionSource, PreloadedDeletes, ReadBuffers, ScalarFnExprExt, SecondaryIndex,
    SeekGranularity, ShareId, StrictComparison, UpperBound, ZoneBounds, ZoneSelection, ZoneSource,
};
pub use plan::{
    ConstantEvidenceSource, PinnedArcKey, Plan, RowDomain, RowRestriction, RowSpan, RowVisibility,
    UnnestNullHandling, UnnestSpec,
};
pub use session::{ScanSession, ScanSessionExt};
pub use split::{Split, Splitter, SplitterBuilder, SplitterProgress, SplitterState};
pub use sync::{FlightTable, RowLimit, Waiter};
