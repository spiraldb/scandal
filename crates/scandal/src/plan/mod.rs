//! Core Plan IR (`Plan`) and sub-plan helpers.

mod aggregate;
mod aggregate_order;
mod bounds;
mod emit;
mod evidence;
mod fields;
mod float_extremum;
pub(crate) use aggregate_order::SumBounds;
pub mod combinators;
pub(crate) mod demand;
mod questions;
pub mod traits;
pub mod unnest;

mod chunk_deletes;
mod dictionary;
mod domain;
pub use dictionary::DictionaryCoverage;
mod integer_sum;
mod nullable_sum;
pub use integer_sum::{IntegerSum, SumWidth};
pub use nullable_sum::NullableSum;
mod format_compute;
mod list;
pub(crate) use format_compute::{FormatDispatch, FormatJob, FormatQueue, FormatReply};
mod node_task;
#[cfg(feature = "merge")]
pub(crate) mod ordered;
mod partitions;
mod preload_deletes;
pub(crate) mod projection;
mod restriction;
mod runs;
pub use restriction::RowRestriction;
mod sequence;
#[cfg(all(test, any(feature = "probe", feature = "merge")))]
pub(crate) mod test_rows;
mod value_bound;
mod visibility;
mod work_units;
mod zone_selection;
mod zones;
pub use zones::{IndexBinding, ZoneBinding};

use std::hash::{Hash, Hasher};
use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_err};

pub use chunk_deletes::ChunkDeletes;
pub use combinators::{
    CastLeaf, ConstantEvidenceSource, ConstantLeaf, FieldMapping, FileDefault, RemapFieldSource,
    RowIdLeaf, SchemaEvolution, TargetField,
};
pub(crate) use combinators::{OrderingMapping, SchemaProjection};
pub use demand::{PredicateId, SubtreeOutput, SubtreePredicate, SubtreeRestrictions};
pub use domain::{RowDomain, RowSpan};
pub use list::ListMapping;
pub(crate) use list::ListSelection;
pub(crate) use node_task::{NodeResources, NodeTask};
pub use partitions::PartitionList;
pub use questions::EvidenceView;
pub use runs::PlanRun;
pub use sequence::{PartitionSequence, SelectedPartition};
pub use traits::{
    Accumulator, AccumulatorRef, AggRequest, AggregateArgs, AggregateDTypes, AggregateEmptyOptions,
    AggregateFn, AggregateFnId, AggregateFnRef, AggregateFnSatisfaction, AggregateFnVTable,
    AggregateFnVTableExt, Arity, ArrayExprExt, AsyncLeafNode, Between, BetweenOptions,
    BooleanOperator, BoundExpression, BoundFieldExt, BoundIndex, ChildName, ColumnOrdering,
    ColumnSelection, CompareOperator, ConjunctSatisfaction, DecodeContext, DeleteSource,
    DynAccumulator, DynamicExprUpdates, DynamicExpression, DynamicExpressionOptions,
    DynamicExpressionSource, Emit, EvidenceCost, ExecutionArgs, ExpansionScope, Expression, Field,
    FieldMask, FieldMaskExt, FieldName, FieldOrdinal, FieldPath, FieldPathSet, FieldSource,
    FloatOrder, IndexEvidence, IoContext, IoRequest, KeySlice, Lambda, LazyNode, LeafNode,
    LowerBound, NumericOperator, NumericalAggregateOpts, PartitionRowIndex, PartitionSource,
    PreloadedDeletes, ReadBuffers, ReadDiscovery, ReadPreview, ResidentAggregates, RootIndex,
    RowSet, ScalarCompareMode, ScalarEmptyOptions, ScalarFnExecutionResult, ScalarFnExprExt,
    ScalarFnId, ScalarFnVTable, ScalarFnVTableExt, SecondaryIndex, SeekGranularity, ShareId,
    SortOrder, SplitAdvice, SplitCost, StrictComparison, TotalOrderFloatExtremum,
    TotalOrderFloatOpts, TotalOrderFloatPartial, UpperBound, ZoneBounds, ZoneSelection, ZoneSource,
    ZoneStatRequest, and, and_collect, between, bound, case_when, cast, checked_add, col, compare,
    compare_with_mode, dynamic, dynamic_expression, eq, get_item, gt, gt_eq, ilike, in_list,
    in_list_of, is_nan, is_not_null, is_null, like, list_contains, list_transform, lit, lt, lt_eq,
    mask, masks_for_indices, not, not_eq, not_ilike, not_like, numeric, or, or_collect, pack, root,
    select, select_exclude, var,
};
pub(crate) use traits::{BoundProjection, MetadataSource, SlotId};
pub use unnest::{UnnestNullHandling, UnnestSpec};
pub use value_bound::{MetadataRequest, ValueBound};

/// ABA-safe identity map/set key pinning an [`Arc<T>`] for the key's entire lifetime.
///
/// Hashes the data pointer (`Arc::as_ptr(&self.0) as *const () as usize`) and compares pointer
/// identity via [`Arc::ptr_eq`], guaranteeing that the referent allocation cannot be freed and
/// recycled at the same address while this key resides in a cache or hash table.
pub struct PinnedArcKey<T: ?Sized>(Arc<T>);

impl<T: ?Sized> PinnedArcKey<T> {
    /// Wraps `arc` in an identity-hashed [`PinnedArcKey`].
    #[inline]
    #[must_use]
    pub const fn new(arc: Arc<T>) -> Self {
        Self(arc)
    }

    /// Borrows the pinned [`Arc<T>`].
    #[inline]
    #[must_use]
    pub const fn arc(&self) -> &Arc<T> {
        &self.0
    }

    /// Consumes the key and returns the inner [`Arc<T>`].
    #[inline]
    #[must_use]
    pub fn into_inner(self) -> Arc<T> {
        self.0
    }
}

impl<T: ?Sized> Clone for PinnedArcKey<T> {
    #[inline]
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T: ?Sized> std::fmt::Debug for PinnedArcKey<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("PinnedArcKey")
            .field(&(Arc::as_ptr(&self.0) as *const ()))
            .finish()
    }
}

impl<T: ?Sized> PartialEq for PinnedArcKey<T> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl<T: ?Sized> Eq for PinnedArcKey<T> {}

impl<T: ?Sized> Hash for PinnedArcKey<T> {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        (Arc::as_ptr(&self.0) as *const () as usize).hash(state);
    }
}

impl<T: ?Sized> From<Arc<T>> for PinnedArcKey<T> {
    #[inline]
    fn from(arc: Arc<T>) -> Self {
        Self::new(arc)
    }
}

/// Row-level visibility constraint on a [`Plan`] child.
#[derive(Clone, Debug)]
pub enum RowVisibility {
    /// Preloaded request candidates in the child's physical coordinate system.
    /// Never proves a predicate or compacts the physical extent.
    Preloaded(RowRestriction),
    /// Stored visibility resolved via a [`DeleteSource`], independent of whether
    /// the source lists live or deleted rows.
    Deferred(Arc<dyn DeleteSource>),
}

/// Concrete physical plan IR: pattern-matched directly with plain Rust `match` (zero VTable downcasts).
#[derive(Clone, Debug)]
pub enum Plan {
    /// Horizontal partitions in physical order, stored or supplied on demand.
    Concat(PartitionSequence),
    Struct {
        row_count: u64,
        fields: Arc<dyn FieldSource>,
    },
    /// Statistics bound to the child's physical rows. See [Plan::zoned].
    Zoned {
        data: Arc<Plan>,
        zones: ZoneBinding,
    },
    /// A lookup bound to this exact child snapshot and physical row mapping.
    Indexed {
        data: Arc<Plan>,
        index: IndexBinding,
    },
    Dict {
        dtype: DType,
        codes: Arc<Plan>,
        values: Arc<Plan>,
        coverage: DictionaryCoverage,
        share_id: ShareId,
        shared_values: bool,
    },
    /// Row visibility constraint (preloaded request candidates or deferred stored deletes)
    /// in the child's physical coordinate system.
    Visibility {
        data: Arc<Plan>,
        visibility: RowVisibility,
    },
    /// Parent metadata selects positions in a separate element domain.
    List {
        row_count: u64,
        dtype: DType,
        mapping: ListMapping,
        elements: Arc<Plan>,
        validity: Option<Arc<Plan>>,
    },
    /// A terminal reader that may suspend before returning its array.
    AsyncLeaf(Arc<dyn AsyncLeafNode>),
    Lazy(Arc<dyn LazyNode>),
    Leaf(Arc<dyn LeafNode>),
    /// Zero-row plan node with a known output [`DType`] (eliminates per-format empty leaf boilerplate).
    Empty {
        dtype: DType,
    },
}

impl Plan {
    /// Wraps `data` with a preloaded [`RowRestriction`].
    #[must_use]
    pub const fn selected(data: Arc<Self>, restriction: RowRestriction) -> Self {
        Self::Visibility {
            data,
            visibility: RowVisibility::Preloaded(restriction),
        }
    }

    /// Wraps `data` with a deferred [`DeleteSource`].
    #[must_use]
    pub fn deleted(data: Arc<Self>, deletes: Arc<dyn DeleteSource>) -> Self {
        Self::Visibility {
            data,
            visibility: RowVisibility::Deferred(deletes),
        }
    }

    /// Gather lookups on this physical domain before any zone partition
    /// is processed. Retain the partitions in order and cross no selection,
    /// delete, layout, or coordinate boundary.
    pub(crate) fn detach_indexes(self: &Arc<Self>) -> (Vec<Arc<dyn SecondaryIndex>>, Arc<Self>) {
        let mut child = self;
        let mut indexes = Vec::new();
        let mut partitions = smallvec::SmallVec::<[&Arc<dyn ZoneSource>; 1]>::new();
        let mut suffix = self;
        let mut rebuild = 0;
        loop {
            child = match child.as_ref() {
                Self::Indexed { data, index } => {
                    if let Some(source) = index.source(data) {
                        indexes.push(source.clone());
                    }
                    // Everything below the deepest lookup can be shared unchanged.
                    suffix = data;
                    rebuild = partitions.len();
                    data
                }
                Self::Zoned { data, zones } => {
                    if let Some(source) = zones.partition(data) {
                        partitions.push(source);
                    }
                    data
                }
                _ => break,
            };
        }
        let mut data = suffix.clone();
        for zones in partitions.into_iter().take(rebuild).rev() {
            data = Arc::new(Self::zoned(data, zones.clone()));
        }
        (indexes, data)
    }

    /// Look through secondary indexes without changing child coordinates.
    #[must_use]
    pub fn without_indexes(&self) -> &Self {
        let mut plan = self;
        while let Self::Indexed { data, .. } = plan {
            plan = data;
        }
        plan
    }

    /// A materialized child may be empty even though its declared span was nonempty.
    /// An unopened file estimating zero rows still requires discovery.
    #[must_use]
    pub fn is_proven_empty(&self) -> bool {
        self.row_domain() == RowDomain::Exact(0)
    }

    /// Positional masks cannot use an estimate, even when it is zero.
    pub(crate) fn require_exact_physical_rows(&self, operation: &str) -> VortexResult<u64> {
        self.row_domain()
            .exact_rows()
            .ok_or_else(|| vortex_err!("{operation} require exact physical row counts"))
    }

    /// Dictionary codes address the entire values domain in its own coordinates.
    pub fn dictionary_value_rows(&self) -> VortexResult<RowSet> {
        let count = self.require_exact_physical_rows("dictionary values")?;
        Ok(RowSet::from_range(0..count))
    }

    /// Physical rows before deletes, possibly estimated for lazy plans.
    #[must_use]
    pub fn row_domain(&self) -> RowDomain {
        match self {
            Self::Struct { row_count, .. } | Self::List { row_count, .. } => {
                RowDomain::Exact(*row_count)
            }
            Self::Concat(seq) => seq.row_domain(),
            Self::Zoned { data, .. }
            | Self::Indexed { data, .. }
            | Self::Visibility { data, .. } => data.row_domain(),
            Self::Dict { codes, .. } => codes.row_domain(),
            Self::AsyncLeaf(node) => RowDomain::Exact(node.row_count()),
            Self::Lazy(node) => node.row_domain(),
            Self::Leaf(node) => RowDomain::Exact(node.row_count()),
            Self::Empty { .. } => RowDomain::Exact(0),
        }
    }

    /// Returns the logical output `DType` of this plan node.
    #[must_use]
    pub fn dtype(&self) -> &DType {
        match self {
            Self::Dict { dtype, .. } | Self::List { dtype, .. } => dtype,
            Self::Concat(seq) => seq.dtype(),
            Self::Struct { fields, .. } => fields.dtype(),
            Self::Zoned { data, .. }
            | Self::Indexed { data, .. }
            | Self::Visibility { data, .. } => data.dtype(),
            Self::AsyncLeaf(node) => node.dtype(),
            Self::Lazy(node) => node.dtype(),
            Self::Leaf(node) => node.dtype(),
            Self::Empty { dtype } => dtype,
        }
    }

    /// Returns the optional physical sort order certified by resident metadata.
    #[must_use]
    pub fn physical_ordering(&self) -> Option<Vec<ColumnOrdering>> {
        match self {
            Self::Lazy(node) => node.physical_ordering(),
            Self::Zoned { data, .. }
            | Self::Indexed { data, .. }
            | Self::Visibility { data, .. } => data.physical_ordering(),
            Self::Concat(PartitionSequence::Stored(parts)) if parts.len() == 1 => {
                parts[0].physical_ordering()
            }
            _ => None,
        }
    }

    /// Resolves the optional physical [`crate::cache::PlanCacheIdentity`] of this plan tree.
    ///
    /// - `Lazy`, `Struct`, `Leaf` delegate directly to their node's `cache_identity()`.
    /// - `Zoned` and `Indexed` delegate to `data.cache_identity()`.
    /// - `Deleted` fails closed unless **both** `data.cache_identity()` and `deletes.cache_digest()`
    ///   return `Some`, folding the delete digest into [`crate::cache::PlanCacheIdentity::with_delete_digest`].
    /// - Request restrictions have no persisted cache identity.
    /// - Multi-file `PartitionSequence`, `Dict`, `List`, and `AsyncLeaf` return `None`.
    #[must_use]
    pub fn cache_identity(&self) -> Option<crate::cache::PlanCacheIdentity> {
        match self {
            Self::Lazy(node) => node.cache_identity(),
            Self::Struct { fields, .. } => fields.cache_identity(),
            Self::Leaf(node) => node.cache_identity(),
            Self::Zoned { data, .. } | Self::Indexed { data, .. } => data.cache_identity(),
            Self::Visibility {
                data,
                visibility: RowVisibility::Deferred(deletes),
            } => {
                let base = data.cache_identity()?;
                let del_digest = deletes.cache_digest()?;
                Some(base.with_delete_digest(del_digest))
            }
            Self::Visibility {
                visibility: RowVisibility::Preloaded(_),
                ..
            }
            | Self::Concat(_)
            | Self::Dict { .. }
            | Self::List { .. }
            | Self::AsyncLeaf(_)
            | Self::Empty { .. } => None,
        }
    }
}
