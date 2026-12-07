//! Core Plan IR (`Chunking`, `Plan`) and sub-plan helpers.

pub mod combinators;
pub mod dict;
pub mod indexed;
pub mod query;
pub mod traits;
pub mod unnest;

use std::sync::Arc;

use vortex_array::dtype::DType;

pub use combinators::{
    CastLeaf, ConstantEvidenceSource, ConstantLeaf, FieldMapping, RemapFieldTable, RowIdLeaf,
};
pub use indexed::IndexedSplit;
pub use query::ScanQuery;
pub use unnest::{UnnestNullHandling, UnnestSpec};
pub use traits::{
    Accumulator, AccumulatorRef, AggRequest, AggregateArgs, AggregateDTypes, AggregateEmptyOptions,
    AggregateFn, AggregateFnId, AggregateFnRef, AggregateFnSatisfaction, AggregateFnVTable,
    AggregateFnVTableExt, Arity, ArrayExprExt, Between, BetweenOptions, BooleanOperator,
    BoundExpression, ChildName, ColMask, CompareOperator, ConjunctSatisfaction, DeleteSource,
    DynAccumulator, DynamicExprUpdates, DynamicExpression, DynamicExpressionOptions,
    DynamicExpressionSource, Emit, EvalCx, EvidenceCost, EvidenceSource, ExecutionArgs, Expression,
    Field, FieldId, FieldMask, FieldMaskOps, FieldName, FieldPath, FieldPathSet, FieldTable,
    FloatOrder, IndexEvidence, IoCx, IoRequest, KeySlice, Lambda, LazyNode, LeafNode, NestedNode,
    NumericOperator, NumericalAggregateOpts, PlanSequence, ReadBuffers, RowSet, ScalarCompareMode,
    ScalarEmptyOptions, ScalarFnExecutionResult, ScalarFnExprExt, ScalarFnId, ScalarFnVTable,
    ScalarFnVTableExt, SeekGranularity, ShareId, SlotId, SortOrder, StrictComparison, ZoneBounds,
    ZoneMask, and, and_collect, between, bound, case_when, cast, checked_add, col, compare,
    compare_with_mode, dynamic, dynamic_expression, eq, get_item, gt, gt_eq, ilike, in_list,
    in_list_of, is_nan, is_not_null, is_null, like, list_contains, list_transform, lit, lt, lt_eq,
    mask, not, not_eq, not_ilike, not_like, numeric, or, or_collect, pack, root, select,
    select_exclude, var,
};

/// Output chunk boundary contract for emitted batches.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Chunking {
    /// Slice `StructArray` fields to the local union of projected columns' chunk cuts within a morsel,
    /// and sub-slice giant compressed runs (e.g., `RunEnd`) to `max_rows` before canonicalization.
    /// Zero nested `ChunkedArray`s (prevents `vortex-cuda` crashes & preserves DuckDB `ReusableDict`).
    Aligned { max_rows: usize },
    /// Fixed target batch size (ideal for 5,000-column ultra-wide Arrow scans where chunk unions fragment).
    Unaligned { target_rows: usize },
}

/// Concrete physical plan IR: pattern-matched directly with plain Rust `match` (zero VTable downcasts).
#[derive(Clone, Debug)]
pub enum Plan {
    Concat {
        row_count: u64,
        dtype: DType,
        children: Vec<Arc<Plan>>,
    },
    /// Random-access sequence of child plans materialized synchronously on demand by workers.
    Sequence(Arc<dyn PlanSequence>),
    Struct {
        row_count: u64,
        fields: Arc<dyn FieldTable>,
    },
    Indexed {
        data: Arc<Plan>,
        evidence: Arc<dyn EvidenceSource>,
    },
    Dict {
        codes: Arc<Plan>,
        values: Arc<Plan>,
        all_values_referenced: bool,
        share_id: ShareId,
    },
    Deleted {
        data: Arc<Plan>,
        deletes: Arc<dyn DeleteSource>,
    },
    /// Built-in two-phase list assembly (`offsets` + `validity` wave -> `elements` wave -> `ListArray`).
    List {
        row_count: u64,
        dtype: DType,
        offsets: Arc<Plan>,
        elements: Arc<Plan>,
        validity: Option<Arc<Plan>>,
    },
    Nested(Arc<dyn NestedNode>),
    Lazy(Arc<dyn LazyNode>),
    Leaf(Arc<dyn LeafNode>),
}

impl Plan {
    /// Returns the total logical row count of this plan node.
    #[must_use]
    pub fn row_count(&self) -> u64 {
        match self {
            Self::Concat { row_count, .. }
            | Self::Struct { row_count, .. }
            | Self::List { row_count, .. } => *row_count,
            Self::Sequence(seq) => seq.row_count(),
            Self::Indexed { data, .. } | Self::Deleted { data, .. } => data.row_count(),
            Self::Dict { codes, .. } => codes.row_count(),
            Self::Nested(node) => node.row_count(),
            Self::Lazy(node) => node.row_count(),
            Self::Leaf(node) => node.row_count(),
        }
    }

    /// Returns the logical output `DType` of this plan node.
    #[must_use]
    pub fn dtype(&self) -> &DType {
        match self {
            Self::Concat { dtype, .. } | Self::List { dtype, .. } => dtype,
            Self::Sequence(seq) => seq.dtype(),
            Self::Struct { fields, .. } => fields.dtype(),
            Self::Indexed { data, .. } | Self::Deleted { data, .. } => data.dtype(),
            Self::Dict { values, .. } => values.dtype(),
            Self::Nested(node) => node.dtype(),
            Self::Lazy(node) => node.dtype(),
            Self::Leaf(node) => node.dtype(),
        }
    }
}
