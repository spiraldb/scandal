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
//! [Scan::builder_with_scheduler]. Binding validates the original physical
//! domain before a worker can discover, compact or publish any rows.
//! [Layout::prepare] accepts the same query for reusable metadata. Each
//! [PreparedScan::start] allocates a fresh execution over the shared root.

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
pub mod format;
pub mod host;
pub mod io;
pub mod kernel;
#[cfg(feature = "merge")]
pub mod merge;
pub mod morsel;
pub mod operator;
pub mod plan;
#[cfg(feature = "probe")]
pub mod probe;
pub mod scan;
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
pub use format::Layout;
pub use format::request::ScanRequest;
pub use io::{
    ByteRead, DeviceId, DispatchPriority, FetchPriority, IoIntent, IoLimits, IoRequest,
    IoRequestId, IoResponse, IoScheduler, IoScope, IoSession, MemoryPlacement, ObjectId,
    ObjectIdentity, ObjectSpec, PhysicalRead, PhysicalReadId, PhysicalReadResult, ReadBatch,
    ReadHint, ReadTarget,
};
pub use kernel::{
    CoalesceConfig, CompressedProbe, Cursor, DuplicateKeyPolicy, KeyEncode, KeyMergeResult, KeyRun,
    KeyRunEncoder, LateMatCostGate, LateMatDecision, LateMaterializationMode, LoserTree,
    NullsOrder, ObjectLatencyProfile, ProbeKey, RowSet, SortDirection, SortOrder, ZoneGallop,
    ZoneKeySpan,
};
#[cfg(any(feature = "probe", feature = "merge"))]
pub use kernel::{CompositeKeySpec, RowKey, RowKeyTable, RowKeyView, SortKeyColumn};
#[cfg(feature = "merge")]
pub use merge::{Merge, MergeProgress, MergeState};
pub use morsel::{
    CanonicalSlots, ColumnCache, ConjunctEwmaTable, DictShortCircuit, ListReadState, ListRegime,
};
pub use plan::traits::{
    Accumulator, AccumulatorRef, AggRequest, AggregateArgs, AggregateDTypes, AggregateEmptyOptions,
    AggregateFn, AggregateFnId, AggregateFnRef, AggregateFnSatisfaction, AggregateFnVTable,
    AggregateFnVTableExt, ArrayExprExt, Between, BetweenOptions, BoundExpression, ColMask,
    ConjunctSatisfaction, DeleteSource, DynAccumulator, DynamicExprUpdates, DynamicExpression,
    DynamicExpressionOptions, DynamicExpressionSource, Emit, EvidenceCost, Expression, Field,
    FieldId, FieldMask, FieldMaskOps, FieldName, FieldPath, FieldPathSet, FieldTable,
    IndexEvidence, KeySlice, Lambda, LazyNode, LeafDecodeContext, LeafNode, LowerBound, NestedNode,
    NodeIo, NumericalAggregateOpts, PartitionRowIndex, PartitionSource, PreloadedDeletes,
    ReadBuffers, ScalarFnExprExt, SecondaryIndex, SeekGranularity, ShareId, SlotId,
    StrictComparison, UpperBound, ZoneBounds, ZoneSelection, ZoneSource,
};
pub use plan::{
    Chunking, ConstantEvidenceSource, PinnedArcKey, Plan, RowDomain, RowRestriction, RowSpan,
    UnnestNullHandling, UnnestSpec,
};
#[cfg(feature = "probe")]
pub use probe::{
    CompositeKey, FileCursor, KeySchema, KeyStream, MatchMode, RandomProbe, RandomProbeBatch,
    RandomProbeProgress, RandomProbeState, RandomProbeStats, RandomProbeWave, RowAddress,
    SortedProbe, SortedProbeOrderMode, SortedProbeProgress, SortedProbeState, SortedProbeStats,
};
pub use scan::{
    ComputeResult, Frontier, InlineExecutor, IssuedCompute, Morsel, PreparedScan, Scan,
    ScanBuilder, ScanOptions, ScanOrder, ScanWorker, SubtreeRanking, WorkerExecutor,
    WorkerProgress, WorkerStats, WorkerStep,
};
pub use session::{ScanSession, ScanSessionExt};
pub use split::{Split, Splitter, SplitterProgress, SplitterState};
pub use sync::{FlightTable, OrderBuffer, OrderedSpanCompletion, RowLimit, Waiter};

/// Unified Vortex scan engine selection across DataFusion, DuckDB, and benchmark CLIs.
///
/// Configured via the `VORTEX_SCAN` environment variable (`v1`, `v2`, `v3`, or `v3+opt`), with
/// backwards-compatible fallback to legacy `VORTEX_SCAN_V3=1` and `VORTEX_SCAN_V2=1`.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ScanEngineMode {
    /// Legacy `LayoutReader`-based V1 scan.
    #[default]
    V1 = 1,
    /// Planner-driven V2 scan (`vortex-scan::planning`).
    V2 = 2,
    /// Sans-IO V3 scan (`scandal`), strict drop-in parity (no host optimizer rules).
    V3 = 3,
    /// Sans-IO V3 scan with host physical optimizer rules enabled (Top-K late materialization,
    /// best-first file/zone scheduling, aggregate & compressed group-by pushdown).
    V3Opt = 4,
}

impl ScanEngineMode {
    /// Environment variable name controlling the default scan mode (`v1|v2|v3|v3+opt`).
    pub const ENV_VAR: &'static str = "VORTEX_SCAN";

    /// Parses a scan mode string (`v1`, `v2`, `v3`, `v3+opt`, `v3_opt`, `v3-opt`).
    #[must_use]
    pub fn parse_str(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "v1" | "1" => Some(Self::V1),
            "v2" | "2" => Some(Self::V2),
            "v3" | "3" => Some(Self::V3),
            "v3+opt" | "v3_opt" | "v3-opt" | "v3opt" => Some(Self::V3Opt),
            _ => None,
        }
    }

    /// Reads the scan mode from `VORTEX_SCAN` (falling back to legacy `VORTEX_SCAN_V3=1` and
    /// `VORTEX_SCAN_V2=1` if `VORTEX_SCAN` is unset). Returns `None` if no env var is set.
    #[must_use]
    pub fn from_env_opt() -> Option<Self> {
        if let Ok(val) = std::env::var(Self::ENV_VAR)
            && let Some(mode) = Self::parse_str(&val)
        {
            return Some(mode);
        }
        if std::env::var("VORTEX_SCAN_V3").is_ok_and(|v| v == "1") {
            return Some(Self::V3);
        }
        if std::env::var("VORTEX_SCAN_V2").is_ok_and(|v| v == "1") {
            return Some(Self::V2);
        }
        None
    }

    /// Reads the scan mode from the environment, defaulting to [`Self::V1`].
    #[must_use]
    pub fn from_env() -> Self {
        Self::from_env_opt().unwrap_or(Self::V1)
    }

    /// Canonical string representation (`"v1"`, `"v2"`, `"v3"`, `"v3+opt"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::V1 => "v1",
            Self::V2 => "v2",
            Self::V3 => "v3",
            Self::V3Opt => "v3+opt",
        }
    }

    /// Returns `true` for [`Self::V2`].
    #[must_use]
    pub const fn uses_v2(self) -> bool {
        matches!(self, Self::V2)
    }

    /// Returns `true` for [`Self::V3`] or [`Self::V3Opt`].
    #[must_use]
    pub const fn uses_v3(self) -> bool {
        matches!(self, Self::V3 | Self::V3Opt)
    }

    /// Returns `true` for [`Self::V3Opt`].
    #[must_use]
    pub const fn uses_v3_opt(self) -> bool {
        matches!(self, Self::V3Opt)
    }

    /// Converts from the `repr(u8)` discriminant.
    #[must_use]
    pub const fn from_u8(v: u8) -> Self {
        match v {
            2 => Self::V2,
            3 => Self::V3,
            4 => Self::V3Opt,
            _ => Self::V1,
        }
    }
}

impl std::fmt::Display for ScanEngineMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for ScanEngineMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse_str(s)
            .ok_or_else(|| format!("invalid scan mode '{s}'; expected one of: v1, v2, v3, v3+opt"))
    }
}
