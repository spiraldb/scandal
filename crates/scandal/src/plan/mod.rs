//! Core Plan IR (`Chunking`, `Plan`) and sub-plan helpers.

pub mod combinators;
pub mod dict;
pub mod traits;
pub mod zoned;

use std::sync::Arc;

use vortex_array::dtype::DType;

pub use combinators::{
    CastLeaf, ConstantLeaf, ConstantZoneSource, FieldMapping, RemapFieldTable, RowIdLeaf,
};

pub use traits::{
    Accumulator, AccumulatorRef, AggRequest, AggregateArgs, AggregateDTypes, AggregateEmptyOptions,
    AggregateFn, AggregateFnId, AggregateFnRef, AggregateFnSatisfaction, AggregateFnVTable,
    AggregateFnVTableExt, BoundExpression, ColMask, DeleteSource, DynAccumulator, Emit, EvalCx,
    Field, FieldId, FieldMask, FieldMaskOps, FieldName, FieldPath, FieldPathSet, FieldTable, IoCx,
    IoRequest, KeySlice, LazyNode, LeafNode, NestedNode, NumericalAggregateOpts, ReadBuffers,
    RowSet, SeekGranularity, ShareId, SlotId, SortOrder, StatExpr, StatOp, ZoneBounds, ZoneMask,
    ZoneSource,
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
    Struct {
        row_count: u64,
        fields: Arc<dyn FieldTable>,
    },
    Zoned {
        data: Arc<Plan>,
        zones: Arc<dyn ZoneSource>,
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
    Nested(Arc<dyn NestedNode>),
    Lazy(Arc<dyn LazyNode>),
    Leaf(Arc<dyn LeafNode>),
}

impl Plan {
    /// Returns the total logical row count of this plan node.
    #[must_use]
    pub fn row_count(&self) -> u64 {
        match self {
            Self::Concat { row_count, .. } | Self::Struct { row_count, .. } => *row_count,
            Self::Zoned { data, .. } | Self::Deleted { data, .. } => data.row_count(),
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
            Self::Concat { dtype, .. } => dtype,
            Self::Struct { fields, .. } => fields.dtype(),
            Self::Zoned { data, .. } | Self::Deleted { data, .. } => data.dtype(),
            Self::Dict { values, .. } => values.dtype(),
            Self::Nested(node) => node.dtype(),
            Self::Lazy(node) => node.dtype(),
            Self::Leaf(node) => node.dtype(),
        }
    }
}
