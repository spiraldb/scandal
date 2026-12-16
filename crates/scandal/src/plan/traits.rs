//! The 6 plain dyn-compatible plug-in traits and plan-facing descriptor types.

mod opening;
pub use opening::{BlockLookahead, OpeningBlocks};

use crate::io::read_batch::{PlacedBuffer, TaskInputs};
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::aggregate_fn::combined::Combined;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::mean::Mean;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
pub use vortex_array::aggregate_fn::{
    Accumulator, AccumulatorRef, AggregateArgs, AggregateDTypes, AggregateFn, AggregateFnId,
    AggregateFnRef, AggregateFnSatisfaction, AggregateFnVTable, AggregateFnVTableExt,
    DynAccumulator, EmptyOptions as AggregateEmptyOptions, NumericalAggregateOpts,
};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
pub use vortex_array::dtype::{Field, FieldMask, FieldName, FieldPath, FieldPathSet};
pub use vortex_array::expr::BoundExpression;
pub use vortex_array::scalar::NumericOperator;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::scalar_fn::builtin::get_item::GetItem;
pub use vortex_array::scalar_fn::builtin::operators::{
    BooleanOperator, CompareMode as ScalarCompareMode, CompareOperator, FloatOrder,
};
pub use vortex_array::scalar_fn::{
    Arity, ChildName, EmptyOptions as ScalarEmptyOptions, ExecutionArgs, ScalarFnExecutionResult,
    ScalarFnId, ScalarFnVTable, ScalarFnVTableExt,
};
use vortex_array::{ArrayRef, Columnar, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{MetadataRequest, RowSpan, ValueBound};
use crate::compile::evidence::ZoneFacts;
use crate::format::{ExpansionRequest, PlanPart};
pub use vortex_expr::{
    ArrayExprExt, Expression, Lambda, ScalarFnExprExt, and, and_collect, bound, cast, checked_add,
    col, compare, compare_with_mode, eq, get_item, gt, gt_eq, is_not_null, lit, lt, lt_eq, mask,
    not, not_eq, numeric, or, or_collect, pack, root, var,
};
pub use vortex_functions::between::{Between, BetweenOptions, StrictComparison};
pub use vortex_functions::dynamic::DynamicExprUpdates;
pub use vortex_functions::dynamic_expression::{
    DynamicExpression, DynamicExpressionOptions, DynamicExpressionSource,
};
pub use vortex_functions::expr::{
    between, case_when, dynamic, dynamic_expression, ilike, in_list, in_list_of, is_nan, is_null,
    like, list_contains, list_transform, not_ilike, not_like, select, select_exclude,
};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

pub use super::unnest::{UnnestNullHandling, UnnestSpec};
pub use crate::io::IoRequest;
use crate::io::{
    FormatBatch, IoScheduler, IoScope, IoSession, ObjectId, ObjectSpec, ReadBatch, ReadTarget,
};
use crate::kernel::morsel::DEFAULT_WORKERS;
pub use crate::kernel::{RowSet, SortOrder};
use crate::morsel::{CanonicalSlots, ColumnCache};
use crate::plan::Plan;

/// Identifier for shared dictionary values across morsels.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct ShareId(pub u64);

/// Dense compile-time slot identifier (`0..K`) assigned to each referenced [`FieldPath`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SlotId(pub usize);

/// Column / field ordinal within a `FieldSource`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FieldOrdinal(pub usize);

/// Seek granularity supported by a `LeafNode`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SeekGranularity {
    Row,
    RowGroup,
}

/// Relative cost of splitting inside an unaligned interior boundary of a leaf or field source.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum SplitCost {
    #[default]
    Cheap,
    Moderate,
    Expensive,
}

/// Format-supplied split alignment and cost hints used by [`crate::split::Splitter`] to snap
/// sub-slices onto natural page, block, or vector boundaries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SplitAdvice {
    pub interior_cost: SplitCost,
    pub alignment_rows: u64,
    pub preferred_cuts: Arc<[u64]>,
    pub estimated_bytes: u64,
}

impl SplitAdvice {
    /// Snaps `target` strictly inside `bounds` (`cut > bounds.start && cut < bounds.end`) to
    /// the nearest cut in `preferred_cuts` within `max_drift`, or if `preferred_cuts` is empty
    /// and `alignment_rows > 0`, to the nearest multiple of `alignment_rows` within `max_drift`
    /// strictly inside `bounds`.
    #[must_use]
    pub fn snap_cut(&self, target: u64, bounds: Range<u64>, max_drift: u64) -> Option<u64> {
        if bounds.start >= bounds.end || bounds.end - bounds.start < 2 {
            return None;
        }
        if !self.preferred_cuts.is_empty() {
            return self
                .preferred_cuts
                .iter()
                .copied()
                .filter(|&c| c > bounds.start && c < bounds.end && c.abs_diff(target) <= max_drift)
                .min_by_key(|&c| (c.abs_diff(target), c));
        }
        if self.alignment_rows == 0 {
            return None;
        }
        let a = self.alignment_rows;
        let q = target / a;
        let down = q.checked_mul(a);
        let up = q.checked_add(1).and_then(|k| k.checked_mul(a));
        let first_in = (bounds.start / a)
            .checked_add(1)
            .and_then(|k| k.checked_mul(a));
        let last_in = ((bounds.end - 1) / a).checked_mul(a);
        [down, up, first_in, last_in]
            .into_iter()
            .flatten()
            .filter(|&c| c > bounds.start && c < bounds.end && c.abs_diff(target) <= max_drift)
            .min_by_key(|&c| (c.abs_diff(target), c))
    }

    /// Selects the highest-priority anchor advice by `(interior_cost, estimated_bytes)`.
    #[must_use]
    pub fn choose_anchor(candidates: impl IntoIterator<Item = Self>) -> Option<Self> {
        candidates
            .into_iter()
            .max_by_key(|c| (c.interior_cost, c.estimated_bytes))
    }
}

/// Per-conjunct satisfaction state carried across pending subtrees and `Morsel`s (`0` heap allocs on `None`/`All`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum ConjunctSatisfaction {
    /// No rows in the current scope are proven satisfied yet.
    #[default]
    None,
    /// Every surviving row in the current scope is proven satisfied (`0` filter I/O and `0` filter CPU).
    All,
    /// Satisfied by a dynamic conjunct at `dyn_gen`; degrades to `None` as soon as `version() != dyn_gen`.
    AllAtGen(u64),
    /// No scan residual for this morsel. The host rechecks this term.
    /// This is never evidence that any row satisfied the predicate.
    Omitted(Option<u64>),
    /// Strict subset of rows proven satisfied (e.g. 9 interior zones satisfied, 1 boundary zone unsatisfied).
    Partial(RowSet),
}

impl ConjunctSatisfaction {
    /// Only read the generation for a proof that depends on it.
    pub(crate) fn covers_at(&self, version: impl FnOnce() -> Option<u64>) -> bool {
        match self {
            Self::All => true,
            Self::AllAtGen(generation) => version() == Some(*generation),
            Self::Omitted(generation) => version() == *generation,
            Self::None | Self::Partial(_) => false,
        }
    }

    /// Constructs `AllAtGen(g)` for dynamic conjuncts and `All` for static conjuncts.
    #[inline]
    #[must_use]
    pub const fn satisfied_for(dyn_gen: Option<u64>) -> Self {
        match dyn_gen {
            Some(g) => Self::AllAtGen(g),
            None => Self::All,
        }
    }

    /// Returns `true` iff every surviving row is already proven satisfied.
    #[inline]
    #[must_use]
    pub const fn is_all(&self) -> bool {
        matches!(self, Self::All | Self::AllAtGen(_))
    }

    /// Returns `true` iff no rows are proven satisfied.
    #[inline]
    #[must_use]
    pub const fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    /// Returns the rows inside `active_rows` that still require residual predicate evaluation.
    #[must_use]
    pub fn unsatisfied_rows(&self, active_rows: &RowSet) -> RowSet {
        match self {
            Self::None | Self::Omitted(_) => active_rows.clone(),
            Self::All | Self::AllAtGen(_) => RowSet::empty(),
            Self::Partial(sat) => active_rows.difference(sat),
        }
    }

    /// Unions `newly_satisfied` into `self` and upgrades to `Self::All` if all `active_rows` are covered.
    pub fn merge_satisfied(&mut self, newly_satisfied: &RowSet, active_rows: &RowSet) {
        if self.is_all() || newly_satisfied.is_empty() {
            return;
        }
        let combined = match self {
            Self::None | Self::Omitted(_) => newly_satisfied.intersect(active_rows),
            Self::All | Self::AllAtGen(_) => return,
            Self::Partial(prev) => prev.union(newly_satisfied).intersect(active_rows),
        };
        if combined.is_empty() {
            *self = Self::None;
        } else if combined.len() == active_rows.len() {
            *self = Self::All;
        } else {
            *self = Self::Partial(combined);
        }
    }

    /// Slices and left-shifts `self` into child window `[offset..end)` with `local_live` surviving rows.
    #[must_use]
    pub fn slice_to_window(&self, offset: u64, end: u64, local_live: &RowSet) -> Self {
        match self {
            Self::None | Self::Omitted(_) => Self::None,
            Self::All => Self::All,
            Self::AllAtGen(g) => Self::AllAtGen(*g),
            Self::Partial(sat) => {
                // A subtree can retain the owner's coordinates. Clip before
                // intersecting two fragmented masks so each claim only touches
                // the proof runs that overlap its live rows.
                let shifted = if offset == 0 {
                    let Some(rows) = local_live.bounds() else {
                        return Self::None;
                    };
                    sat.intersect_range(rows.start..rows.end.min(end))
                } else {
                    RowSpan::new(offset..end).selection_to_local(sat)
                };
                let relevant = shifted.intersect(local_live);
                if relevant.is_empty() {
                    Self::None
                } else if relevant.len() == local_live.len() {
                    Self::All
                } else {
                    Self::Partial(relevant)
                }
            }
        }
    }
}

/// Safe, $O(K)$ [`FieldMask`] stepping, index resolution, and `DType` projection helpers.
#[derive(Copy, Clone, Debug, Default)]
pub struct FieldMaskOps;

impl FieldMaskOps {
    /// Steps `masks` one level into `field` without ever calling `FieldPath::starts_with_field`
    /// (which panics on `FieldPath::root()` and `Field::ElementType`).
    #[must_use]
    pub fn step(masks: &[FieldMask], field: &Field) -> Vec<FieldMask> {
        let mut out = Vec::new();
        for mask in masks {
            match mask {
                FieldMask::All => return vec![FieldMask::All],
                FieldMask::Prefix(fp) => match fp.parts().split_first() {
                    None => return vec![FieldMask::All],
                    Some((first, rest)) if first == field => {
                        if rest.is_empty() {
                            return vec![FieldMask::All];
                        }
                        out.push(FieldMask::Prefix(FieldPath::from(rest.to_vec())));
                    }
                    Some(_) => {}
                },
                FieldMask::Exact(fp) => match fp.parts().split_first() {
                    None => return vec![FieldMask::All],
                    Some((first, rest)) if first == field => {
                        if rest.is_empty() {
                            return vec![FieldMask::All];
                        }
                        out.push(FieldMask::Exact(FieldPath::from(rest.to_vec())));
                    }
                    Some(_) => {}
                },
            }
        }
        out
    }

    /// Resolves top-level `StructFields` indices selected by `masks` in strictly $O(K)$ when
    /// `!masks.iter().any(FieldMask::matches_all)` (preserving 10,000-column `S2` projections).
    #[must_use]
    pub fn resolve_struct_indices(dtype: &DType, masks: &[FieldMask]) -> Vec<usize> {
        let DType::Struct(sf, _) = dtype else {
            return Vec::new();
        };
        let nfields = sf.nfields();
        if masks.is_empty() {
            return Vec::new();
        }
        if masks.iter().any(FieldMask::matches_all) {
            return (0..nfields).collect();
        }
        let mut out = Vec::with_capacity(masks.len());
        for mask in masks {
            let (FieldMask::Exact(fp) | FieldMask::Prefix(fp)) = mask else {
                continue;
            };
            if let Some(Field::Name(name)) = fp.parts().first()
                && let Some(idx) = sf.find(name)
            {
                out.push(idx);
            }
        }
        out.sort_unstable();
        out.dedup();
        out
    }

    /// Converts top-level field indices into exact single-step [`FieldMask`]s against `dtype` in $O(K)$.
    #[must_use]
    pub fn from_field_indices(dtype: &DType, indices: &[usize]) -> Vec<FieldMask> {
        match dtype {
            DType::Struct(sf, _) => indices
                .iter()
                .filter_map(|&idx| sf.field_name(idx))
                .map(|name| FieldMask::Exact(FieldPath::from_name(name.clone())))
                .collect(),
            DType::List(elem, _) | DType::FixedSizeList(elem, _, _) => {
                if let DType::Struct(sf, _) = elem.as_ref() {
                    return indices
                        .iter()
                        .filter_map(|&idx| sf.field_name(idx))
                        .map(|name| {
                            FieldMask::Exact(
                                FieldPath::root()
                                    .push(Field::ElementType)
                                    .push(name.clone()),
                            )
                        })
                        .collect();
                }
                if indices.contains(&0) {
                    vec![FieldMask::All]
                } else {
                    Vec::new()
                }
            }
            _ => {
                if indices.contains(&0) {
                    vec![FieldMask::All]
                } else {
                    Vec::new()
                }
            }
        }
    }

    /// Recursively projects `dtype` under `masks`.
    #[must_use]
    pub fn project_dtype(dtype: &DType, masks: &[FieldMask]) -> DType {
        if masks.iter().any(FieldMask::matches_all) {
            return dtype.clone();
        }
        match dtype {
            DType::Struct(sf, nullability) => {
                let indices = Self::resolve_struct_indices(dtype, masks);
                let mut names = Vec::with_capacity(indices.len());
                let mut types = Vec::with_capacity(indices.len());
                for idx in indices {
                    if let (Some(name), Some(ft)) = (sf.field_name(idx), sf.field_by_index(idx)) {
                        let sub = Self::step(masks, &Field::Name(name.clone()));
                        names.push(name.clone());
                        types.push(Self::project_dtype(&ft, &sub));
                    }
                }
                let field_names: FieldNames = names.into_iter().collect();
                DType::Struct(StructFields::new(field_names, types), *nullability)
            }
            DType::List(elem, nullability) => {
                let sub = Self::step(masks, &Field::ElementType);
                if sub.is_empty() {
                    dtype.clone()
                } else {
                    DType::List(Arc::new(Self::project_dtype(elem, &sub)), *nullability)
                }
            }
            DType::FixedSizeList(elem, size, nullability) => {
                let sub = Self::step(masks, &Field::ElementType);
                if sub.is_empty() {
                    dtype.clone()
                } else {
                    DType::FixedSizeList(
                        Arc::new(Self::project_dtype(elem, &sub)),
                        *size,
                        *nullability,
                    )
                }
            }
            _ => dtype.clone(),
        }
    }

    /// Extracts `Some(FieldPath)` iff `expr` is a pure `GetItem` chain from `BoundExpression::Root`
    /// (`FieldPath::root()` when `expr` is `BoundExpression::Root`), or `None` for compound expressions.
    #[must_use]
    pub fn pure_field_path(expr: &BoundExpression) -> Option<FieldPath> {
        extract_pure_field_path(expr)
    }

    /// Extracts the top-level `FieldOrdinal` when `expr` is a pure column reference (`FieldOrdinal(idx)` on
    /// `DType::Struct`, or `FieldOrdinal(0)` on a non-struct single-column root).
    #[must_use]
    pub fn top_field_ordinal(expr: &BoundExpression) -> Option<FieldOrdinal> {
        extract_top_field_ordinal(expr)
    }

    /// Check all direct root accesses before using a predicate across schemas.
    /// A whole-row dependency, missing field or implicit cast requires a residual.
    pub(crate) fn unchanged_inputs(expr: &BoundExpression, schemas: &[&DType]) -> bool {
        if expr.is_root() {
            return false;
        }
        if expr.children().iter().any(BoundExpression::is_root) {
            return schemas
                .iter()
                .all(|schema| Self::physical_field(expr, schema).is_some());
        }
        expr.children()
            .iter()
            .all(|child| Self::unchanged_inputs(child, schemas))
    }

    /// Resolve a direct column against the schema that owns its statistics. Request ordinals
    /// may differ after projection or reordering. A nullable parent can introduce nulls
    /// absent from child statistics, and a nested path needs its own evidence.
    #[must_use]
    pub fn physical_field(input: &BoundExpression, physical: &DType) -> Option<FieldOrdinal> {
        if input.is_root() {
            return (!physical.is_struct() && physical == input.dtype()).then_some(FieldOrdinal(0));
        }
        let name = input.as_opt::<GetItem>()?;
        let [root] = input.children() else {
            return None;
        };
        if !root.is_root() || root.dtype().is_nullable() || physical.is_nullable() {
            return None;
        }
        let fields = physical.as_struct_fields_opt()?;
        let idx = fields.find(name)?;
        (fields.field_by_index(idx)? == *input.dtype()).then_some(FieldOrdinal(idx))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ColumnSelectionKind {
    All,
    Indices(Vec<FieldOrdinal>),
    Masks(Vec<FieldMask>),
}

/// Plan-facing column / nested-path projection selector.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnSelection(ColumnSelectionKind);

impl ColumnSelection {
    /// Selects all columns.
    #[must_use]
    pub fn all() -> Self {
        Self(ColumnSelectionKind::All)
    }

    /// Creates a sorted, deduplicated `ColumnSelection` from top-level `ids`.
    #[must_use]
    pub fn from_indices(mut ids: Vec<FieldOrdinal>) -> Self {
        ids.sort_unstable();
        ids.dedup();
        Self(ColumnSelectionKind::Indices(ids))
    }

    /// Creates a `ColumnSelection` from explicit [`FieldMask`]s (supporting arbitrary-depth nested paths).
    #[must_use]
    pub fn from_masks(masks: Vec<FieldMask>) -> Self {
        if masks.iter().any(FieldMask::matches_all) {
            Self(ColumnSelectionKind::All)
        } else {
            Self(ColumnSelectionKind::Masks(masks))
        }
    }

    /// Creates a `ColumnSelection` from exact [`FieldPath`]s (e.g. `field_path!(user.address.zip)`).
    #[must_use]
    pub fn from_paths(paths: impl IntoIterator<Item = FieldPath>) -> Self {
        let masks: Vec<FieldMask> = paths.into_iter().map(FieldMask::Exact).collect();
        Self::from_masks(masks)
    }

    /// Returns `true` if all columns are selected.
    #[must_use]
    pub fn is_all(&self) -> bool {
        matches!(self.0, ColumnSelectionKind::All)
    }

    /// Returns the sorted, deduplicated field indices if represented as top-level `Indices`.
    #[must_use]
    pub fn indices(&self) -> Option<&[FieldOrdinal]> {
        match &self.0 {
            ColumnSelectionKind::Indices(ids) => Some(ids),
            ColumnSelectionKind::All | ColumnSelectionKind::Masks(_) => None,
        }
    }

    /// Returns the explicit [`FieldMask`] slice if constructed from `FieldMask`s / `FieldPath`s.
    #[must_use]
    pub fn field_masks(&self) -> Option<&[FieldMask]> {
        match &self.0 {
            ColumnSelectionKind::Masks(masks) => Some(masks),
            ColumnSelectionKind::All | ColumnSelectionKind::Indices(_) => None,
        }
    }

    /// Resolves this selector into a `Vec<FieldMask>` against `dtype` in $O(K)$.
    #[must_use]
    pub fn to_field_masks(&self, dtype: &DType) -> Vec<FieldMask> {
        match &self.0 {
            ColumnSelectionKind::All => vec![FieldMask::All],
            ColumnSelectionKind::Masks(masks) => masks.clone(),
            ColumnSelectionKind::Indices(ids) => match dtype {
                DType::Struct(sf, _) => ids
                    .iter()
                    .filter_map(|id| sf.field_name(id.0))
                    .map(|name| FieldMask::Exact(FieldPath::from_name(name.clone())))
                    .collect(),
                _ => {
                    if ids.contains(&FieldOrdinal(0)) {
                        vec![FieldMask::All]
                    } else {
                        Vec::new()
                    }
                }
            },
        }
    }

    /// Returns `true` if the given top-level field may be referenced by this mask.
    #[must_use]
    pub fn may_contain(&self, id: FieldOrdinal) -> bool {
        match &self.0 {
            ColumnSelectionKind::All => true,
            ColumnSelectionKind::Indices(ids) => ids.binary_search(&id).is_ok(),
            ColumnSelectionKind::Masks(masks) => !masks.is_empty(),
        }
    }

    /// Checks whether top-level `id` is referenced under `dtype` (exact even for `ColumnSelectionKind::Masks`!).
    #[must_use]
    pub fn contains_field(&self, id: FieldOrdinal, dtype: &DType) -> bool {
        match &self.0 {
            ColumnSelectionKind::All => true,
            ColumnSelectionKind::Indices(ids) => ids.binary_search(&id).is_ok(),
            ColumnSelectionKind::Masks(masks) => match dtype {
                DType::Struct(sf, _) => {
                    let Some(name) = sf.field_name(id.0) else {
                        return false;
                    };
                    masks.iter().any(|m| match m {
                        FieldMask::All => true,
                        FieldMask::Exact(fp) | FieldMask::Prefix(fp) => {
                            fp.parts().is_empty()
                                || matches!(fp.parts().first(), Some(Field::Name(n)) if n == name)
                        }
                    })
                }
                _ => id == FieldOrdinal(0) && !masks.is_empty(),
            },
        }
    }

    /// Returns `true` if no columns/paths are selected.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        match &self.0 {
            ColumnSelectionKind::All => false,
            ColumnSelectionKind::Indices(ids) => ids.is_empty(),
            ColumnSelectionKind::Masks(masks) => masks.is_empty(),
        }
    }
}

impl From<Vec<FieldMask>> for ColumnSelection {
    fn from(masks: Vec<FieldMask>) -> Self {
        Self::from_masks(masks)
    }
}

impl From<&[FieldMask]> for ColumnSelection {
    fn from(masks: &[FieldMask]) -> Self {
        Self::from_masks(masks.to_vec())
    }
}

impl From<FieldPathSet> for ColumnSelection {
    fn from(set: FieldPathSet) -> Self {
        Self::from_paths(set)
    }
}

/// Plan-facing I/O context passed to async plug-in methods.
///
/// An operator polls these futures on its driver. Keep I/O, state transitions
/// and publication there. Submit owned CPU work (parsing, decoding, probing
/// indexes and evaluating expressions) through [IoContext::compute], including
/// when the inputs are resident. Child operations inherit this policy via
/// [IoContext::child_scope].
#[derive(Debug)]
pub struct IoContext<'a> {
    pub(super) dispatch: super::FormatDispatch,
    scope: &'a IoScope,
    session: &'a mut IoSession,
    opening_tail: Option<Box<(ObjectId, ByteBuffer)>>,
    pub(super) task_inputs: Option<&'a Arc<TaskInputs>>,
    pub(crate) file_metadata_sink: Option<&'a Arc<dyn crate::format::FileMetadataSink>>,
    late_mat_gate: crate::kernel::LateMatCostGate,
}

impl<'a> IoContext<'a> {
    /// Borrow the issuing scope and its session for a format operation.
    #[must_use]
    pub fn new(scope: &'a IoScope, session: &'a mut IoSession) -> Self {
        Self {
            scope,
            session,
            opening_tail: None,
            dispatch: scope.format_dispatch.clone(),
            task_inputs: scope.task_inputs.as_ref(),
            file_metadata_sink: None,
            late_mat_gate: crate::kernel::LateMatCostGate::new(),
        }
    }

    /// Only for probes polled once with a no-op waker. Never execute a
    /// scheduled format kernel while checking for an immediate answer.
    pub(crate) fn immediate(&mut self) -> IoContext<'_> {
        let sink = self.file_metadata_sink;
        IoContext {
            dispatch: super::FormatDispatch::Inspect,
            ..self.for_metadata(sink)
        }
    }

    pub(crate) fn immediate_proof(&mut self) -> IoContext<'_> {
        if self.inline_compute() {
            self.for_metadata(self.file_metadata_sink)
        } else {
            self.immediate()
        }
    }

    pub(crate) fn compute_queue(&self) -> Option<Arc<super::FormatQueue>> {
        match &self.dispatch {
            super::FormatDispatch::Operator(queue) => queue.upgrade(),
            _ => None,
        }
    }

    /// A standalone caller supplies its own execution context. Inspection
    /// must decline a kernel even though it never queues one.
    pub(crate) fn inline_compute(&self) -> bool {
        matches!(self.dispatch, super::FormatDispatch::Inline)
    }

    /// Lend the adapter its observer only for the current metadata operation.
    pub(crate) fn for_metadata<'b>(
        &'b mut self,
        sink: Option<&'b Arc<dyn crate::format::FileMetadataSink>>,
    ) -> IoContext<'b> {
        IoContext {
            scope: self.scope,
            session: self.session,
            opening_tail: None,
            dispatch: self.dispatch.clone(),
            task_inputs: self.task_inputs,
            late_mat_gate: self.late_mat_gate,
            file_metadata_sink: sink,
        }
    }

    /// Configures the active [`crate::kernel::LateMatCostGate`] for format tasks.
    pub const fn set_late_mat_gate(&mut self, gate: crate::kernel::LateMatCostGate) {
        self.late_mat_gate = gate;
    }

    /// Returns the active [`crate::kernel::LateMatCostGate`].
    #[must_use]
    pub const fn late_mat_gate(&self) -> crate::kernel::LateMatCostGate {
        self.late_mat_gate
    }

    /// Returns the `IoScheduler`.
    #[must_use]
    pub fn scheduler(&self) -> &Arc<IoScheduler> {
        self.scope.scheduler()
    }

    /// Describe neighboring metadata that may ride the next required read.
    /// These hints never initiate transfers. The scan scope owns them until
    /// a sibling consumes them or the scan closes.
    pub fn announce_metadata(
        &mut self,
        object: ObjectId,
        ranges: impl Iterator<Item = std::ops::Range<u64>>,
    ) {
        self.scope.announce_metadata(object, ranges);
    }

    /// Prefer a parallel directory over serial pointer chasing when each
    /// continuation costs a network round trip. A host charging retained
    /// buffers must be able to make progress one mandatory block at a time.
    #[must_use]
    pub fn prefer_parallel_discovery(&self, object: ObjectId) -> bool {
        self.admission_width(None) > 1
            && !self
                .scheduler()
                .budget()
                .is_some_and(|budget| budget.reserves_host_io())
            && self
                .scheduler()
                .latency_profile(object)
                .is_some_and(|profile| profile.is_high_latency())
    }

    /// Limit directory lookahead by scheduler concurrency, in-flight credit,
    /// and a standard remote round trip of bytes. Object-specific limits or
    /// a chain of dependencies can still require multiple physical waves.
    #[must_use]
    pub fn admit_directory_batch(&self, blocks: usize, block_bytes: u64) -> bool {
        let limits = self.scheduler().limits();
        let width = limits
            .concurrency
            .min(crate::io::IoLimits::object_storage().concurrency);
        let bytes = (blocks as u64).saturating_mul(block_bytes);
        blocks <= width
            && bytes <= crate::kernel::ObjectLatencyProfile::object_store().round_trip_bytes()
            && (limits.in_flight_bytes == 0 || bytes <= limits.in_flight_bytes as u64)
    }

    /// Bound independent child operations even when physical reads are unlimited.
    /// A smaller execution or storage limit takes precedence. Delete sources and
    /// standalone opens can run without a worker hint.
    #[must_use]
    pub fn admission_width(&self, request: Option<&ExpansionRequest>) -> usize {
        let workers = request
            .map(|request| request.hints().expected_workers)
            .filter(|&workers| workers > 0)
            .unwrap_or(DEFAULT_WORKERS);
        self.scheduler()
            .limits()
            .concurrency
            .min(workers)
            .clamp(1, DEFAULT_WORKERS)
    }

    /// Register a physical object for this execution before requesting its bytes.
    /// Without a host binding, register directly on the scheduler.
    pub fn bind_object(&self, object: &ObjectSpec) -> VortexResult<ObjectId> {
        self.scope.bind_object(object)
    }

    /// Offer an acknowledged suffix from the same object revision to this open.
    /// A child operation cannot inherit it. The original buffer owns its charge.
    pub fn set_opening_tail(&mut self, id: ObjectId, tail: ByteBuffer) -> VortexResult<()> {
        if !self
            .scheduler()
            .object_len(id)
            .is_some_and(|size| tail.len() as u64 <= size)
        {
            vortex_bail!("opening suffix needs a known extent covering its bytes");
        }
        self.opening_tail = Some(Box::new((id, tail)));
        Ok(())
    }

    /// Consume the host-supplied suffix once, only for its matching binding.
    pub(crate) fn take_opening_tail(&mut self, id: ObjectId) -> Option<ByteBuffer> {
        self.opening_tail
            .take_if(|tail| tail.0 == id)
            .map(|tail| tail.1)
    }

    /// Isolate a nested operation's I/O lifetime while retaining the host binding.
    #[must_use]
    pub fn child_scope(&self) -> IoScope {
        let mut child = self.scope.child();
        child.format_dispatch.clone_from(&self.dispatch);
        child.task_inputs = self.task_inputs.cloned();
        child
    }

    /// Returns the format-agnostic scan-global [`crate::io::MetadataCache`].
    #[must_use]
    pub fn metadata_cache(&self) -> &Arc<crate::io::MetadataCache> {
        self.scheduler().metadata_cache()
    }

    /// Publish all slots and sibling hints before exposing the completion
    /// handle. A format cannot suspend on its own unpublished batch.
    pub fn submit_batch(
        &mut self,
        builder: crate::io::ReadBatchBuilder,
        priority: crate::io::FetchPriority,
    ) -> FormatBatch<'a> {
        FormatBatch::submit(
            self.scope,
            self.session,
            self.task_inputs.map(Arc::as_ref),
            builder,
            priority,
        )
    }

    /// A detached consumer drives its own completion after this context
    /// expires. Its results must remain available without a scope retry.
    pub fn submit_detached(
        &mut self,
        target: ReadTarget,
        priority: crate::io::FetchPriority,
    ) -> ReadBatch {
        let mut builder = crate::io::ReadBatchBuilder::with_capacity(1);
        builder.add_fetch(target);
        self.scope.submit_batch(self.session, builder, priority)
    }

    /// Stage and publish a batch now. The returned batch owns its completion
    /// slots, leaving the context available to issue independent reads.
    /// Buffers are returned in request order, without retaining them in the scope.
    pub fn submit_fetch<T: IntoIterator<Item = ReadTarget>>(
        &mut self,
        targets: T,
        priority: crate::io::FetchPriority,
    ) -> FormatBatch<'a> {
        self.submit_fetches(targets, priority, false)
    }

    fn submit_fetches<T: IntoIterator<Item = ReadTarget>>(
        &mut self,
        targets: T,
        priority: crate::io::FetchPriority,
        retain: bool,
    ) -> FormatBatch<'a> {
        let targets = targets.into_iter();
        let mut builder = crate::io::ReadBatchBuilder::with_capacity(targets.size_hint().0);
        for target in targets {
            builder.add_fetch_retained(target, retain);
        }
        self.submit_batch(builder, priority)
    }

    /// Submits `targets` as `Demand` fetches, flushes on `self.session` under `self.scope`,
    /// and awaits all buffers via `ReadBatch` without spawning sub-scopes or sub-sessions.
    pub async fn fetch(
        &mut self,
        targets: impl IntoIterator<Item = ReadTarget>,
    ) -> VortexResult<ReadBuffers> {
        self.fetch_with_options(targets, crate::io::FetchPriority::Normal, false)
            .await
    }

    /// Submits `targets` as `Demand` fetches with `scope_retain = true` (retaining completed
    /// buffers / tail slabs under `self.scope`), flushes, and awaits all buffers.
    pub async fn fetch_retained(
        &mut self,
        targets: impl IntoIterator<Item = ReadTarget>,
    ) -> VortexResult<ReadBuffers> {
        self.fetch_with_options(targets, crate::io::FetchPriority::Normal, true)
            .await
    }

    /// Submits `targets` with explicit `priority` and `retain_in_scope`, flushes under
    /// `self.scope`, and awaits all buffers.
    pub async fn fetch_with_options(
        &mut self,
        targets: impl IntoIterator<Item = ReadTarget>,
        priority: crate::io::FetchPriority,
        retain_in_scope: bool,
    ) -> VortexResult<ReadBuffers> {
        let batch = self.submit_fetches(targets, priority, retain_in_scope);
        let mut entries = batch.entries().await?;
        for ((target, _), _) in &mut entries {
            if matches!(target.read, crate::io::ByteRead::Suffix { .. }) {
                target.read = target
                    .read
                    .resolve_suffix(self.scheduler().object_len(target.object));
            }
        }
        Ok(ReadBuffers::from_placed_entries(entries))
    }
}

const READ_BUFFERS_SORT_THRESHOLD: usize = 16;

#[inline]
const fn read_target_key(target: &ReadTarget) -> (u32, u8, u64, u32) {
    match target.read {
        crate::io::ByteRead::Range {
            byte_offset: offset,
            len_bytes: len,
            ..
        } => (target.object.0, 0, offset, len),
        crate::io::ByteRead::Suffix { len_bytes: len } => (target.object.0, 1, 0, len),
    }
}

#[inline]
const fn placement_key(placement: crate::io::MemoryPlacement) -> (u8, u32) {
    match placement {
        crate::io::MemoryPlacement::Host => (0, 0),
        crate::io::MemoryPlacement::Device(dev) => (1, dev.0),
    }
}

#[inline]
const fn placed_target_key(
    target: &ReadTarget,
    placement: crate::io::MemoryPlacement,
) -> ((u32, u8, u64, u32), (u8, u32)) {
    (read_target_key(target), placement_key(placement))
}

/// Plan-facing read buffers passed to `LeafNode::decode` and `LeafNode::probe_sorted`.
///
/// Uses an L1-friendly linear scan for small batches (`<= 16` buffers) and sorts in-place for
/// $O(\log C)$ binary-search lookup on wide tables (e.g. `1,000–5,000` columns).
#[derive(Clone, Debug, Default)]
pub struct ReadBuffers {
    entries: Vec<PlacedBuffer>,
    sorted: bool,
}

impl ReadBuffers {
    /// Creates an empty `ReadBuffers` handle.
    #[must_use]
    pub fn empty() -> Self {
        Self {
            entries: Vec::new(),
            sorted: false,
        }
    }

    /// Creates `ReadBuffers` from `(ReadTarget, BufferHandle)` entries (defaulting placement to `Host`).
    #[must_use]
    pub fn from_entries(entries: Vec<(ReadTarget, BufferHandle)>) -> Self {
        let placed = entries
            .into_iter()
            .map(|(t, b)| ((t, crate::io::MemoryPlacement::Host), b))
            .collect();
        Self::from_placed_entries(placed)
    }

    /// Creates `ReadBuffers` from `((ReadTarget, MemoryPlacement), BufferHandle)` entries.
    #[must_use]
    pub fn from_placed_entries(
        mut entries: Vec<((ReadTarget, crate::io::MemoryPlacement), BufferHandle)>,
    ) -> Self {
        let sorted = entries.len() > READ_BUFFERS_SORT_THRESHOLD;
        if sorted {
            entries.sort_unstable_by_key(|((t, p), _)| placed_target_key(t, *p));
            entries.dedup_by(Self::merge_duplicate);
        } else if entries.len() > 1 {
            // Preserve insertion order and avoid allocating an index for small batches.
            let mut unique = 1;
            for i in 1..entries.len() {
                let (prefix, rest) = entries.split_at_mut(i);
                if !prefix[..unique]
                    .iter_mut()
                    .any(|kept| Self::merge_duplicate(&mut rest[0], kept))
                {
                    if unique != i {
                        entries.swap(unique, i);
                    }
                    unique += 1;
                }
            }
            entries.truncate(unique);
        }
        Self { entries, sorted }
    }

    // ByteRead equality ignores alignment. A completed read can upgrade a
    // carried buffer, so keep its target and handle together in either order.
    fn merge_duplicate(candidate: &mut PlacedBuffer, kept: &mut PlacedBuffer) -> bool {
        let ((target, placement), incoming) = candidate;
        let ((existing, location), current) = kept;
        if target != existing || placement != location {
            return false;
        }
        if (incoming.alignment(), target.read.alignment())
            > (current.alignment(), existing.read.alignment())
        {
            std::mem::swap(candidate, kept);
        }
        true
    }

    /// Consumes `ReadBuffers` into `(ReadTarget, BufferHandle)` entries.
    #[must_use]
    pub fn into_entries(self) -> Vec<(ReadTarget, BufferHandle)> {
        self.entries.into_iter().map(|((t, _), b)| (t, b)).collect()
    }

    /// Total byte length across all buffered entries.
    #[must_use]
    pub fn total_bytes(&self) -> usize {
        self.entries
            .iter()
            .map(|((t, _), _)| t.read.len())
            .fold(0usize, usize::saturating_add)
    }

    /// Consumes `ReadBuffers` into `((ReadTarget, MemoryPlacement), BufferHandle)` entries.
    #[must_use]
    pub fn into_placed_entries(
        self,
    ) -> Vec<((ReadTarget, crate::io::MemoryPlacement), BufferHandle)> {
        self.entries
    }

    /// Merges two [`ReadBuffers`] sets into one, deduplicating by `(ReadTarget, MemoryPlacement)`
    /// so `total_bytes()` never double-counts overlapping entries.
    #[must_use]
    pub fn merged(self, other: Self) -> Self {
        let mut entries = self.entries;
        entries.extend(other.entries);
        Self::from_placed_entries(entries)
    }

    /// Looks up a buffer by `ReadTarget` (matching regardless of `Host` vs `Device` placement when
    /// unique, or preferring `Host` if both exist; use [`Self::get_placed`] for placement-exact lookup).
    #[must_use]
    pub fn get(&self, target: &ReadTarget) -> Option<&BufferHandle> {
        if self.sorted {
            let want = read_target_key(target);
            // Because `Host` sorts before `Device(_)` for the same `ReadTarget`, the first entry
            // with `read_target_key >= want` is `Host` if present, else the first `Device` match.
            let pos = self
                .entries
                .partition_point(|((t, _), _)| read_target_key(t) < want);
            return self
                .entries
                .get(pos)
                .filter(|((t, _), _)| read_target_key(t) == want)
                .map(|(_, b)| b);
        }
        self.entries
            .iter()
            .find(|((t, p), _)| t == target && p.is_host())
            .or_else(|| self.entries.iter().find(|((t, _), _)| t == target))
            .map(|(_, b)| b)
    }

    /// Looks up a buffer by exact `(ReadTarget, MemoryPlacement)`.
    #[must_use]
    pub fn get_placed(
        &self,
        target: &ReadTarget,
        placement: crate::io::MemoryPlacement,
    ) -> Option<&BufferHandle> {
        if self.sorted {
            let want = placed_target_key(target, placement);
            return self
                .entries
                .binary_search_by_key(&want, |((t, p), _)| placed_target_key(t, *p))
                .ok()
                .map(|idx| &self.entries[idx].1);
        }
        self.entries
            .iter()
            .find(|((t, p), _)| t == target && *p == placement)
            .map(|(_, b)| b)
    }

    /// Looks up an exact target and placement with sufficient declared alignment.
    #[must_use]
    pub fn get_request(&self, req: &crate::io::IoRequest) -> Option<&BufferHandle> {
        self.get_placed(&req.target, req.placement())
            .filter(|buf| buf.is_aligned_to(req.alignment()))
    }

    /// Returns `true` if `self` can satisfy `req` either by an exact `(target, placement)` match
    /// or, for unaligned `ByteRead::Range` requests, by an enclosing `ByteRead::Range` buffer for
    /// the same `(object, placement)`.
    #[must_use]
    pub fn satisfies_request(&self, req: &crate::io::IoRequest) -> bool {
        if self.get_request(req).is_some() {
            return true;
        }
        let crate::io::ByteRead::Range {
            byte_offset: offset,
            len_bytes: len,
            alignment,
        } = req.target.read
        else {
            return false;
        };
        if alignment != vortex_buffer::Alignment::of::<u8>() {
            return false;
        }
        let placement = req.placement();
        let Some(end) = offset.checked_add(u64::from(len)) else {
            return false;
        };
        self.entries.iter().any(|((t, p), buf)| {
            if t.object != req.target.object || *p != placement {
                return false;
            }
            if buf.as_host_opt().is_none() {
                return false;
            }
            let crate::io::ByteRead::Range {
                byte_offset: e_off,
                len_bytes: e_len,
                ..
            } = t.read
            else {
                return false;
            };
            let Some(e_end) = e_off.checked_add(u64::from(e_len)) else {
                return false;
            };
            e_off <= offset && end <= e_end
        })
    }

    /// Ensures `self` has an entry for `req.target` at `req.placement()`, slicing an enclosing
    /// host `ByteRead::Range` buffer zero-copy if needed.
    ///
    /// Returns `true` if `req` is present or was materialized, `false` otherwise.
    pub fn ensure_subrange_entry(&mut self, req: &crate::io::IoRequest) -> bool {
        if self.get_request(req).is_some() {
            return true;
        }
        let crate::io::ByteRead::Range {
            byte_offset: offset,
            len_bytes: len,
            alignment,
        } = req.target.read
        else {
            return false;
        };
        if alignment != vortex_buffer::Alignment::of::<u8>() {
            return false;
        }
        let Some(end) = offset.checked_add(u64::from(len)) else {
            return false;
        };
        let Ok(len_usize) = usize::try_from(len) else {
            return false;
        };
        let placement = req.placement();
        let sliced = self.entries.iter().find_map(|((t, p), buf)| {
            if t.object != req.target.object || *p != placement {
                return None;
            }
            let host = buf.as_host_opt()?;
            let crate::io::ByteRead::Range {
                byte_offset: e_off,
                len_bytes: e_len,
                ..
            } = t.read
            else {
                return None;
            };
            let e_end = e_off.checked_add(u64::from(e_len))?;
            if e_off <= offset && end <= e_end {
                let rel = usize::try_from(offset - e_off).ok()?;
                let rel_end = rel.checked_add(len_usize)?;
                if rel_end <= host.len() {
                    return Some(BufferHandle::new_host(host.slice_unaligned(rel..rel_end)));
                }
            }
            None
        });
        if let Some(buf) = sliced {
            self.entries.push(((req.target, placement), buf));
            self.sorted = false;
            true
        } else {
            false
        }
    }

    /// Returns the buffer at `idx`.
    #[must_use]
    pub fn get_index(&self, idx: usize) -> Option<&BufferHandle> {
        self.entries.get(idx).map(|(_, b)| b)
    }

    /// Returns the number of buffers.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` if there are no buffers.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Zero-copy slices `range` from any buffered host `ByteRead::Range` entry covering it on `object_id`.
    #[must_use]
    pub fn slice_range(
        &self,
        object_id: crate::io::ObjectId,
        range: Range<u64>,
    ) -> Option<bytes::Bytes> {
        if range.start > range.end {
            return None;
        }
        if range.is_empty() {
            return Some(bytes::Bytes::new());
        }
        let len = range.end - range.start;
        if let Ok(len_u32) = u32::try_from(len) {
            let exact =
                ReadTarget::new(object_id, crate::io::ByteRead::range(range.start, len_u32));
            if let Some(host) = self.get(&exact).and_then(BufferHandle::as_host_opt) {
                let needed = len as usize;
                if host.len() >= needed {
                    return Some(if host.len() == needed {
                        host.clone().into_bytes()
                    } else {
                        host.slice(0..needed).into_bytes()
                    });
                }
            }
        }
        for ((target, placement), handle) in &self.entries {
            if target.object != object_id || !placement.is_host() {
                continue;
            }
            let crate::io::ByteRead::Range {
                byte_offset: offset,
                ..
            } = target.read
            else {
                continue;
            };
            let Some(host) = handle.as_host_opt() else {
                continue;
            };
            let Some(end) = offset.checked_add(host.len() as u64) else {
                continue;
            };
            if offset <= range.start && range.end <= end {
                let rel_start = usize::try_from(range.start - offset).ok()?;
                let rel_end = usize::try_from(range.end - offset).ok()?;
                return Some(host.slice_unaligned(rel_start..rel_end).into_bytes());
            }
        }
        None
    }
}

/// Plan-facing evaluation context passed to `LeafNode::decode`.
#[derive(Debug)]
pub struct DecodeContext<'a> {
    canonical_slots: &'a CanonicalSlots,
    col_cache: &'a mut ColumnCache,
}

impl<'a> DecodeContext<'a> {
    /// Creates a new `DecodeContext` with shared `CanonicalSlots` and morsel-local `ColumnCache`.
    #[must_use]
    pub fn new(canonical_slots: &'a CanonicalSlots, col_cache: &'a mut ColumnCache) -> Self {
        Self {
            canonical_slots,
            col_cache,
        }
    }

    /// Returns the shared `CanonicalSlots`.
    #[must_use]
    pub fn canonical_slots(&self) -> &CanonicalSlots {
        self.canonical_slots
    }

    /// Returns the morsel-local `ColumnCache`.
    #[must_use]
    pub fn col_cache(&self) -> &ColumnCache {
        self.col_cache
    }

    /// Returns a mutable reference to the morsel-local `ColumnCache`.
    pub fn col_cache_mut(&mut self) -> &mut ColumnCache {
        self.col_cache
    }
}

/// Borrowed sorted key slice for `LeafNode::probe_sorted`.
#[derive(Copy, Clone, Debug)]
pub struct KeySlice<'a> {
    pub data: &'a [u8],
    pub len: usize,
}

/// Zone row-range boundaries for `ZoneSource`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ZoneBounds {
    /// Fixed-width zones (e.g. Vortex `ZonedLayout`), avoiding O(Z) allocation.
    Fixed { rows_per_zone: u64, row_count: u64 },
    /// Ragged per-zone row ranges (e.g. Parquet `ColumnIndex` page spans).
    Ragged(Arc<[Range<u64>]>),
}

impl ZoneBounds {
    /// Only a complete partition of known physical positions can prove rows absent.
    #[must_use]
    pub fn covers_plan(&self, data: &Plan) -> bool {
        data.row_domain()
            .exact_rows()
            .is_some_and(|rows| self.covers(rows))
    }

    /// Whether the zones form a disjoint partition of exactly this domain.
    /// Reject invalid metadata before using it to discard or fold rows.
    #[must_use]
    pub fn covers(&self, row_count: u64) -> bool {
        match self {
            Self::Fixed {
                rows_per_zone,
                row_count: rows,
            } => {
                *rows_per_zone > 0
                    && *rows == row_count
                    && usize::try_from(row_count.div_ceil(*rows_per_zone)).is_ok()
            }
            Self::Ragged(ranges) => {
                let mut cursor = 0;
                for range in ranges.iter() {
                    if range.start != cursor || range.is_empty() {
                        return false;
                    }
                    cursor = range.end;
                }
                cursor == row_count
            }
        }
    }

    /// Returns the number of zones.
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::Fixed {
                rows_per_zone,
                row_count,
            } => {
                if *rows_per_zone == 0 || *row_count == 0 {
                    0
                } else {
                    usize::try_from(row_count.div_ceil(*rows_per_zone)).unwrap_or(usize::MAX)
                }
            }
            Self::Ragged(zones) => zones.len(),
        }
    }

    /// Returns `true` if there are no zones.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the row range `[start..end)` for zone `idx`, if in bounds.
    #[must_use]
    pub fn zone_row_range(&self, idx: usize) -> Option<Range<u64>> {
        match self {
            Self::Fixed {
                rows_per_zone,
                row_count,
            } => {
                if *rows_per_zone == 0 {
                    return None;
                }
                let start = u64::try_from(idx).ok()?.checked_mul(*rows_per_zone)?;
                if start >= *row_count {
                    return None;
                }
                let end = start.saturating_add(*rows_per_zone).min(*row_count);
                Some(start..end)
            }
            Self::Ragged(zones) => zones.get(idx).cloned(),
        }
    }
}

pub use super::zone_selection::ZoneSelection;

/// Directional lower-bound statistic for a zone (`min <= all non-null, non-NaN values`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LowerBound {
    /// Exact minimum non-null, non-NaN value present in the zone.
    Exact(Scalar),
    /// Conservative inclusive lower bound (`bound <= min`), e.g. from prefix-truncated UTF-8/Binary stats.
    InclusiveLower(Scalar),
}

impl LowerBound {
    /// Returns the underlying [`Scalar`] bound.
    #[inline]
    #[must_use]
    pub const fn scalar(&self) -> &Scalar {
        match self {
            Self::Exact(s) | Self::InclusiveLower(s) => s,
        }
    }

    /// Consumes `self` and returns the underlying [`Scalar`].
    #[inline]
    #[must_use]
    pub fn into_scalar(self) -> Scalar {
        match self {
            Self::Exact(s) | Self::InclusiveLower(s) => s,
        }
    }

    /// Returns `true` iff this lower bound is exact.
    #[inline]
    #[must_use]
    pub const fn is_exact(&self) -> bool {
        matches!(self, Self::Exact(_))
    }
}

/// Directional upper-bound statistic for a zone (`all non-null, non-NaN values <= max`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UpperBound {
    /// Exact maximum non-null, non-NaN value present in the zone.
    Exact(Scalar),
    /// Conservative inclusive upper bound (`max <= bound`), e.g. from incremented truncated UTF-8/Binary stats.
    InclusiveUpper(Scalar),
}

impl UpperBound {
    /// Returns the underlying [`Scalar`] bound.
    #[inline]
    #[must_use]
    pub const fn scalar(&self) -> &Scalar {
        match self {
            Self::Exact(s) | Self::InclusiveUpper(s) => s,
        }
    }

    /// Consumes `self` and returns the underlying [`Scalar`].
    #[inline]
    #[must_use]
    pub fn into_scalar(self) -> Scalar {
        match self {
            Self::Exact(s) | Self::InclusiveUpper(s) => s,
        }
    }

    /// Returns `true` iff this upper bound is exact.
    #[inline]
    #[must_use]
    pub const fn is_exact(&self) -> bool {
        matches!(self, Self::Exact(_))
    }
}

/// Cost classification of a [`SecondaryIndex`] for the two-factor Tier-1 `eval_index` ROI gate.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum EvidenceCost {
    /// Zero-I/O in-memory metadata (Parquet footer/ColumnIndex, preloaded Vortex stats).
    #[default]
    InMemory,
    /// Secondary index or external stats requiring `estimated_bytes` of physical I/O.
    RequiresIo { estimated_bytes: usize },
}

/// Row-level narrowing evidence returned by [`SecondaryIndex::eval_index`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum IndexEvidence {
    /// Index cannot narrow this conjunct.
    #[default]
    Unknown,
    /// Superset of matching rows (false positives possible, e.g. Bloom/N-gram -> residual filter runs on candidates).
    Candidates(RowSet),
    /// Exact matching rows (zero false positives, e.g. B-Tree/Roaring bitmap -> conjunct is 100% satisfied on `Exact`).
    Exact(RowSet),
}

impl IndexEvidence {
    /// A lookup uses the child's coordinates even when the child is a window
    /// into a file. Never clip a malformed answer and then treat it as proof.
    pub(crate) fn within_child(self, row_count: u64) -> Self {
        match &self {
            Self::Candidates(rows) | Self::Exact(rows)
                if rows.checked_row_count_within(row_count).is_none() =>
            {
                Self::Unknown
            }
            _ => self,
        }
    }
}

/// Aggregate evaluated by a scan, [`LazyNode::exact_summary`] or [`ZoneSource::eval_aggregate`].
/// Each partial must represent exactly its input rows. Use [`ValueBound`] for conservative bounds.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AggRequest {
    /// `None` for row-count (`COUNT(*)` — 0-I/O fast path);
    /// `Some(BoundExpression)` for column or arbitrary scalar-expression aggregates (e.g. `a * (1 - b)`).
    pub input: Option<BoundExpression>,
    /// Any Vortex built-in or host custom `AggregateFnVTable`.
    pub func: AggregateFnRef,
}

impl FieldOrdinal {
    pub(crate) fn bind_input(self, root_dtype: &DType) -> VortexResult<BoundExpression> {
        match root_dtype {
            DType::Struct(sf, _) => {
                let Some(name) = sf.field_name(self.0) else {
                    vortex_bail!(
                        "FieldOrdinal({}) out of bounds for struct with {} fields",
                        self.0,
                        sf.nfields()
                    );
                };
                BoundExpression::try_new(
                    GetItem.bind(name.clone()),
                    [BoundExpression::new_root(root_dtype.clone())],
                )
            }
            other if self.0 == 0 => Ok(BoundExpression::new_root(other.clone())),
            other => vortex_bail!(
                "FieldOrdinal({}) invalid for non-struct root dtype {other}",
                self.0
            ),
        }
    }
}

impl AggRequest {
    /// Constructs a 0-I/O `COUNT(*)` row-count aggregate request.
    #[must_use]
    pub fn row_count() -> Self {
        Self {
            input: None,
            func: Count.bind(NumericalAggregateOpts::default()),
        }
    }

    /// Constructs an aggregate over a bound `GetItem` chain `path` rooted at `root_dtype`.
    pub fn column(
        root_dtype: &DType,
        path: &FieldPath,
        func: AggregateFnRef,
    ) -> VortexResult<Self> {
        let mut expr = BoundExpression::new_root(root_dtype.clone());
        for part in path.parts() {
            let Field::Name(name) = part else {
                vortex_bail!("AggRequest::column expects struct field names, got {path}");
            };
            expr = BoundExpression::try_new(GetItem.bind(name.clone()), [expr])?;
        }
        Ok(Self {
            input: Some(expr),
            func,
        })
    }

    /// Constructs an aggregate over top-level `field_ordinal` of `root_dtype` (supporting both `DType::Struct`
    /// and single-column non-struct roots when `field_ordinal == FieldOrdinal(0)`).
    pub fn top_field(
        root_dtype: &DType,
        field_ordinal: FieldOrdinal,
        func: AggregateFnRef,
    ) -> VortexResult<Self> {
        Ok(Self::expr(field_ordinal.bind_input(root_dtype)?, func))
    }

    /// Constructs an aggregate directly over a single-column root `col_dtype`.
    #[must_use]
    pub fn root(col_dtype: DType, func: AggregateFnRef) -> Self {
        Self {
            input: Some(BoundExpression::new_root(col_dtype)),
            func,
        }
    }

    /// Constructs an aggregate over an arbitrary pre-bound scalar expression (e.g. `a * (1 - b)`).
    #[must_use]
    pub const fn expr(input: BoundExpression, func: AggregateFnRef) -> Self {
        Self {
            input: Some(input),
            func,
        }
    }

    /// Returns `true` iff this request is `COUNT(*)` (`self.input.is_none()`).
    #[inline]
    #[must_use]
    pub const fn is_row_count(&self) -> bool {
        self.input.is_none()
    }

    /// Floating sums and means for hosts that allow parallel reduction.
    /// Explicit ordering or compensated summation must be handled at binding.
    #[must_use]
    pub fn is_floating_sum(&self) -> bool {
        (self.func.is::<Sum>() || self.func.is::<SumV2>() || self.func.is::<Combined<Mean>>())
            && self
                .input
                .as_ref()
                .is_some_and(|input| input.dtype().is_float())
    }

    /// A partial may precede earlier decoded rows only for functions known
    /// to preserve the result under permutation.
    pub(crate) fn permits_reordered_partials(&self) -> bool {
        self.func.is::<Count>()
            || self.func.is::<super::IntegerSum>()
            || self.func.is::<NullCount>()
            || self.func.is::<NanCount>()
            || self.func.is::<Min>()
            || self.func.is::<Max>()
            || self.func.is::<TotalOrderFloatExtremum>()
            // With signed values or decimals an early overflow can be
            // irreversible even when the sum in physical order fits.
            || ((self.func.is::<Sum>() || self.func.is::<SumV2>())
                && self.input_dtype().is_unsigned_int())
    }

    /// Vortex partials normally merge in input order. Regrouping even
    /// adjacent inputs can hide a transient overflow or change rounding in
    /// a sum (including the sum inside Mean). Those need a separate proof.
    pub(crate) fn permits_concatenated_partials(&self) -> bool {
        if self.func.is::<Sum>() || self.func.is::<SumV2>() || self.func.is::<Combined<Mean>>() {
            return self.input_dtype().is_unsigned_int();
        }
        self.partial_dtype().is_some()
    }

    /// Input element `DType` fed into `self.func` (`DType::Null` for `COUNT(*)`).
    #[must_use]
    pub fn input_dtype(&self) -> DType {
        self.input
            .as_ref()
            .map_or(DType::Null, |e| e.dtype().clone())
    }

    /// Mergeable state consumed by Vortex accumulators and emitted by grouped
    /// scans. A function without a state type cannot be split across groups.
    #[must_use]
    pub fn partial_dtype(&self) -> Option<DType> {
        match &self.input {
            Some(input) => self.func.state_dtype(input.dtype()),
            None => Some(DType::Primitive(PType::U64, Nullability::NonNullable)),
        }
    }

    /// Output scalar `DType` produced by finalizing this aggregate.
    #[must_use]
    pub fn return_dtype(&self) -> Option<DType> {
        if self.input.is_none() {
            Some(DType::Primitive(PType::U64, Nullability::NonNullable))
        } else {
            self.func.return_dtype(self.input.as_ref()?.dtype())
        }
    }

    /// Extracts `Some(FieldPath)` iff `self.input` is a pure `GetItem` chain from `BoundExpression::Root`
    /// (`FieldPath::root()` when `self.input` is `BoundExpression::Root`), or `None` for `COUNT(*)` and
    /// compound scalar expressions.
    #[must_use]
    pub fn pure_field_path(&self) -> Option<FieldPath> {
        extract_pure_field_path(self.input.as_ref()?)
    }

    /// Extracts the top-level `FieldOrdinal` when `self.input` is a pure column reference (`FieldOrdinal(idx)` on
    /// `DType::Struct`, or `FieldOrdinal(0)` on a non-struct single-column root).
    #[must_use]
    pub fn top_field_ordinal(&self) -> Option<FieldOrdinal> {
        extract_top_field_ordinal(self.input.as_ref()?)
    }

    /// The physical column whose statistics describe this input, if any.
    #[must_use]
    pub fn physical_field(&self, physical: &DType) -> Option<FieldOrdinal> {
        FieldMaskOps::physical_field(self.input.as_ref()?, physical)
    }

    /// Extracts minimal [`FieldMask`]s required to evaluate `self.input` on fallback morsels
    /// (empty for `COUNT(*)`, exact maximal `GetItem`/`Select` paths for column/expression aggregates).
    #[must_use]
    pub fn referenced_field_masks(&self) -> Vec<FieldMask> {
        let Some(expr) = &self.input else {
            return Vec::new();
        };
        crate::compile::ScanMasks::referenced_field_masks(expr)
    }

    /// Synthesizes an exact `partial_dtype` `Scalar` from `(stats, zone_rows, col_dtype)` for built-in
    /// Vortex aggregate functions (`Count`, `NullCount`, `NanCount`, `Min`, `Max`, `Sum`, `SumV2`)
    /// when zone statistics are provably exact (`R8`), returning `None` whenever leaf decode is required.
    #[must_use]
    pub fn try_satisfy_from_zone_stats(
        &self,
        stats: Option<&crate::compile::ZoneStats>,
        zone_rows: u64,
        col_dtype: Option<&DType>,
    ) -> Option<Scalar> {
        if self.input.is_none() {
            return self
                .func
                .is::<Count>()
                .then(|| Scalar::primitive(zone_rows, Nullability::NonNullable));
        }
        let _ = self.pure_field_path()?;
        let st = stats?;
        let dt = col_dtype.or_else(|| self.input.as_ref().map(BoundExpression::dtype))?;

        self.column_partial(st, zone_rows, dt)
    }

    /// Options for a stored Vortex sum convertible into this measure.
    #[must_use]
    pub fn stored_sum_options(&self) -> Option<NumericalAggregateOpts> {
        if self.func.is::<super::IntegerSum>() {
            Some(NumericalAggregateOpts::default())
        } else {
            self.func
                .as_opt::<SumV2>()
                .or_else(|| self.func.as_opt::<Sum>())
                .copied()
        }
    }

    /// Convert an exact, non-overflowed stored sum. Legacy sums use zero
    /// for all-null regions, so SQL aggregates also need a non-null witness.
    #[must_use]
    pub fn partial_from_stored_sum(&self, sum: &Scalar, has_values: bool) -> Option<Scalar> {
        let input = self.input.as_ref()?.dtype();
        let expected = Sum.return_dtype(&self.stored_sum_options()?, input)?;
        if sum.is_null() || !sum.dtype().eq_ignore_nullability(&expected) {
            return None;
        }
        if self.func.is::<Sum>() {
            return Some(sum.clone());
        }
        if let Some(width) = self.func.as_opt::<super::IntegerSum>() {
            super::SumWidth::stored(sum, has_values)?;
            return width.repeated(sum, 1);
        }
        if !has_values {
            return None;
        }
        SumV2::partial_from_sum(sum.clone(), false).ok()
    }

    fn column_partial(
        &self,
        st: &crate::compile::ZoneStats,
        zone_rows: u64,
        dt: &DType,
    ) -> Option<Scalar> {
        if let Some(opts) = self.func.as_opt::<Count>() {
            let nc = st.null_count?;
            if nc > zone_rows {
                return None;
            }
            if dt.is_float() && opts.skip_nans {
                let nans = st.nan_count?;
                return Some(Scalar::primitive(
                    zone_rows.saturating_sub(nc).saturating_sub(nans),
                    Nullability::NonNullable,
                ));
            }
            return Some(Scalar::primitive(
                zone_rows.saturating_sub(nc),
                Nullability::NonNullable,
            ));
        }

        if self.func.is::<NullCount>() {
            return st
                .null_count
                .filter(|&nc| nc <= zone_rows)
                .map(|nc| Scalar::primitive(nc, Nullability::NonNullable));
        }

        if self.func.is::<NanCount>() {
            return st
                .nan_count
                .filter(|&nc| nc <= zone_rows)
                .map(|nc| Scalar::primitive(nc, Nullability::NonNullable));
        }

        if let Some(opts) = self.func.as_opt::<Min>() {
            return satisfy_extremum_from_zone_stats(st, zone_rows, dt, opts.skip_nans, false);
        }

        if let Some(opts) = self.func.as_opt::<Max>() {
            return satisfy_extremum_from_zone_stats(st, zone_rows, dt, opts.skip_nans, true);
        }

        if let Some(opts) = self.func.as_opt::<TotalOrderFloatExtremum>() {
            return satisfy_total_order_float_from_zone_stats(st, zone_rows, dt, opts.is_max);
        }

        if let Some(width) = self.func.as_opt::<super::IntegerSum>() {
            let count = zone_rows.checked_sub(st.null_count?)?;
            if count == 0 {
                return Some(Scalar::null(self.func.return_dtype(dt)?));
            }
            let value = st.min.as_ref()?;
            if st.is_exact
                && st.max.as_ref() == Some(value)
                && value.dtype().eq_ignore_nullability(dt)
            {
                return width.repeated(value, count);
            }
            return None;
        }

        let is_sum_v2 = self.func.is::<SumV2>();
        if let Some(opts) = self
            .func
            .as_opt::<Sum>()
            .or_else(|| self.func.as_opt::<SumV2>())
        {
            let ret_dt = self.func.return_dtype(dt)?;
            if st.null_count == Some(zone_rows) {
                let zero = Scalar::zero_value(&ret_dt.as_nonnullable());
                return if is_sum_v2 {
                    SumV2::partial_from_sum(zero, true).ok()
                } else {
                    Some(zero.into_nullable())
                };
            }
            if !opts.skip_nans && dt.is_float() && st.nan_count.is_some_and(|n| n > 0) {
                let nan_s = Scalar::primitive(f64::NAN, Nullability::Nullable);
                return if is_sum_v2 {
                    SumV2::partial_from_sum(nan_s, false).ok()
                } else {
                    Some(nan_s)
                };
            }
            if st.is_exact_constant() {
                let val = st.min.as_ref()?;
                let prod = multiply_constant_sum_scalar(val, zone_rows, &ret_dt)?;
                return if is_sum_v2 {
                    SumV2::partial_from_sum(prod, zone_rows == 0).ok()
                } else {
                    Some(prod)
                };
            }
        }

        None
    }
}

pub(crate) fn extract_pure_field_path(mut cur: &BoundExpression) -> Option<FieldPath> {
    let mut parts_rev = Vec::new();
    loop {
        if cur.is_root() {
            parts_rev.reverse();
            return Some(FieldPath::from(parts_rev));
        }
        if let Some(name) = cur.as_opt::<GetItem>()
            && cur.children().len() == 1
        {
            parts_rev.push(Field::Name(name.clone()));
            cur = cur.child(0);
        } else {
            return None;
        }
    }
}

pub(crate) fn extract_top_field_ordinal(expr: &BoundExpression) -> Option<FieldOrdinal> {
    let fp = extract_pure_field_path(expr)?;
    let mut root = expr;
    while !root.is_root() {
        root = root.children().first()?;
    }
    match fp.parts() {
        [] => Some(FieldOrdinal(0)),
        [Field::Name(name), ..] => root
            .dtype()
            .as_struct_fields_opt()?
            .find(name)
            .map(FieldOrdinal),
        _ => None,
    }
}

fn satisfy_extremum_from_zone_stats(
    st: &crate::compile::ZoneStats,
    zone_rows: u64,
    dt: &DType,
    skip_nans: bool,
    is_max: bool,
) -> Option<Scalar> {
    let nullable_dt = dt.as_nullable();
    if st.null_count == Some(zone_rows) {
        return Some(Scalar::null(nullable_dt));
    }
    if dt.is_float() {
        if !skip_nans {
            if st.nan_count.is_some_and(|n| n > 0) {
                return match dt {
                    DType::Primitive(PType::F32, _) => {
                        Some(Scalar::primitive(f32::NAN, Nullability::Nullable))
                    }
                    DType::Primitive(PType::F64, _) => {
                        Some(Scalar::primitive(f64::NAN, Nullability::Nullable))
                    }
                    _ => None,
                };
            }
            if st.nan_count != Some(0) {
                return None;
            }
        } else if st
            .null_count
            .zip(st.nan_count)
            .is_some_and(|(nc, nans)| nc.saturating_add(nans) == zone_rows)
        {
            return Some(Scalar::null(nullable_dt));
        }
    }
    if !st.is_exact {
        return None;
    }
    let bound = if is_max {
        st.max.as_ref()?
    } else {
        st.min.as_ref()?
    };
    if dt.is_float() && is_float_zero_scalar(bound) {
        return None;
    }
    let nullable_bound = bound.clone().into_nullable();
    if nullable_bound.dtype() == &nullable_dt {
        Some(nullable_bound)
    } else {
        nullable_bound.cast(&nullable_dt).ok()
    }
}

fn is_float_zero_scalar(s: &Scalar) -> bool {
    let Some(prim) = s.as_primitive_opt() else {
        return false;
    };
    match prim.pvalue() {
        Some(PValue::F16(v)) => v.to_f32() == 0.0,
        Some(PValue::F32(v)) => v == 0.0,
        Some(PValue::F64(v)) => v == 0.0,
        _ => false,
    }
}

fn satisfy_total_order_float_from_zone_stats(
    st: &crate::compile::ZoneStats,
    zone_rows: u64,
    dt: &DType,
    is_max: bool,
) -> Option<Scalar> {
    let nullable_dt = dt.as_nullable();
    if st.null_count == Some(zone_rows) {
        return Some(Scalar::null(nullable_dt));
    }
    if !st.is_exact || st.nan_count != Some(0) {
        return None;
    }
    let bound = if is_max {
        st.max.as_ref()?
    } else {
        st.min.as_ref()?
    };
    if is_float_zero_scalar(bound) {
        return None;
    }
    let nullable_bound = bound.clone().into_nullable();
    if nullable_bound.dtype() == &nullable_dt {
        Some(nullable_bound)
    } else {
        nullable_bound.cast(&nullable_dt).ok()
    }
}

fn multiply_constant_sum_scalar(val: &Scalar, count: u64, return_dtype: &DType) -> Option<Scalar> {
    if count == 0 {
        return Some(Scalar::zero_value(&return_dtype.as_nonnullable()).into_nullable());
    }
    if let Some(b) = val.as_bool_opt() {
        let v = if b.value()? { count } else { 0 };
        return Some(Scalar::primitive(v, Nullability::Nullable));
    }
    let prim = val.as_primitive_opt()?;
    let pv = prim.pvalue()?;
    match return_dtype {
        DType::Primitive(PType::I64, _) => {
            let vi: i128 = match pv {
                PValue::I8(v) => i128::from(v),
                PValue::I16(v) => i128::from(v),
                PValue::I32(v) => i128::from(v),
                PValue::I64(v) => i128::from(v),
                _ => return None,
            };
            let prod = vi.checked_mul(i128::from(count));
            match prod.and_then(|p| i64::try_from(p).ok()) {
                Some(sum64) => Some(Scalar::primitive(sum64, Nullability::Nullable)),
                None => Some(Scalar::null(return_dtype.as_nullable())),
            }
        }
        DType::Primitive(PType::U64, _) => {
            let vu: u128 = match pv {
                PValue::U8(v) => u128::from(v),
                PValue::U16(v) => u128::from(v),
                PValue::U32(v) => u128::from(v),
                PValue::U64(v) => u128::from(v),
                _ => return None,
            };
            let prod = vu.checked_mul(u128::from(count));
            match prod.and_then(|p| u64::try_from(p).ok()) {
                Some(sum64) => Some(Scalar::primitive(sum64, Nullability::Nullable)),
                None => Some(Scalar::null(return_dtype.as_nullable())),
            }
        }
        DType::Primitive(PType::F64, _) => {
            #[allow(clippy::cast_precision_loss)]
            let vf = match pv {
                PValue::F16(v) => f64::from(v.to_f32()),
                PValue::F32(v) => f64::from(v),
                PValue::F64(v) => v,
                _ => return None,
            };
            #[allow(clippy::cast_precision_loss)]
            let prod = vf * (count as f64);
            Some(Scalar::primitive(prod, Nullability::Nullable))
        }
        _ => None,
    }
}

/// Output mode of a [`crate::operator::scan::Scan`]: row projection, ungrouped scalar aggregation,
/// streaming partial grouped aggregation (`GROUP BY` / `DISTINCT`), or fused `UNNEST`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Emit {
    /// Emit batches transformed by an open Vortex [`BoundExpression`] (`root()`, `select(...)`, `pack(...)`, or custom `ScalarFnVTable`).
    Project(BoundExpression),
    /// No keys means one global group, even over empty input. Otherwise emit
    /// partial states only for observed keys. An empty measure list with
    /// keys requests DISTINCT. Consumers merge states per key (or deduplicate
    /// keys) across batches and workers before finalization.
    Aggregate {
        keys: Vec<BoundExpression>,
        measures: Vec<AggRequest>,
    },
    /// Fused `UNNEST` over a single `List` / `FixedSizeList` column path with two-phase element
    /// zone pruning + filtering, struct subfield pruning, and `RunEnd`-encoded parent columns.
    Unnest(Box<super::UnnestSpec>),
}

impl Emit {
    /// Reduce to a single global group. By default each worker retains its state.
    #[must_use]
    pub const fn scalar_aggregate(measures: Vec<AggRequest>) -> Self {
        Self::Aggregate {
            keys: Vec::new(),
            measures,
        }
    }

    /// Emit batches of keys and [partial states](AggRequest::partial_dtype)
    /// in columns `[k0, ..., a0, ...]`. Keys may repeat across batches or rows.
    pub fn grouped_aggregate(
        keys: Vec<BoundExpression>,
        measures: Vec<AggRequest>,
    ) -> VortexResult<Self> {
        if keys.is_empty() {
            vortex_bail!("grouped aggregation requires at least one key");
        }
        Ok(Self::Aggregate { keys, measures })
    }

    /// Measures in output order for scalar or grouped reductions.
    #[must_use]
    pub fn aggregates(&self) -> &[AggRequest] {
        match self {
            Self::Aggregate { measures, .. } => measures,
            Self::Project(_) | Self::Unnest(_) => &[],
        }
    }

    /// Grouping expressions and measures for keyed output only.
    #[must_use]
    pub fn group_by(&self) -> Option<(&[BoundExpression], &[AggRequest])> {
        match self {
            Self::Aggregate { keys, measures } if !keys.is_empty() => Some((keys, measures)),
            _ => None,
        }
    }

    /// Both aggregate shapes bypass per-row LIMIT and row ordering.
    #[must_use]
    pub const fn is_aggregate(&self) -> bool {
        matches!(self, Self::Aggregate { .. })
    }

    #[must_use]
    pub const fn is_scalar_aggregate(&self) -> bool {
        matches!(self, Self::Aggregate { keys, .. } if keys.is_empty())
    }

    #[must_use]
    pub const fn is_grouped_aggregate(&self) -> bool {
        matches!(self, Self::Aggregate { keys, .. } if !keys.is_empty())
    }

    /// Projects the entire `root_dtype` unchanged (`BoundExpression::new_root(root_dtype.clone())`).
    #[must_use]
    pub fn project_all(root_dtype: &DType) -> Self {
        Self::Project(BoundExpression::new_root(root_dtype.clone()))
    }

    /// Wraps an already-bound projection expression into [`Emit::Project`].
    #[must_use]
    pub const fn project_expr(expr: BoundExpression) -> Self {
        Self::Project(expr)
    }

    /// Wraps an [`super::UnnestSpec`] into [`Emit::Unnest`].
    #[must_use]
    pub fn unnest(spec: super::UnnestSpec) -> Self {
        Self::Unnest(Box::new(spec))
    }

    /// Projects named top-level struct fields from `root_dtype` via `vortex.select`.
    pub fn project_fields(root_dtype: &DType, names: impl Into<FieldNames>) -> VortexResult<Self> {
        select(names, root()).bind(root_dtype).map(Self::Project)
    }

    /// Projects `root_dtype` under explicit [`FieldMask`]s (handling flat `Select`, nested `Struct`
    /// paths, and `List<Struct>` element pruning via `ListTransform`).
    pub fn project_masks(root_dtype: &DType, masks: &[FieldMask]) -> VortexResult<Self> {
        if masks.iter().any(FieldMask::matches_all) {
            return Ok(Self::project_all(root_dtype));
        }
        let expr = build_projection_expr(root_dtype, masks, root(), 0)?;
        expr.bind(root_dtype).map(Self::Project)
    }

    /// Projects `root_dtype` using a [`ColumnSelection`] (`All`, `Indices`, or nested `Masks`).
    pub fn project_columns(root_dtype: &DType, cols: &ColumnSelection) -> VortexResult<Self> {
        if cols.is_all() {
            return Ok(Self::project_all(root_dtype));
        }
        // Physical demand may be conservative. Explicit ordinals must all
        // resolve before converting them to names. The indices are sorted.
        if let Some(&last) = cols.indices().and_then(|ids| ids.last()) {
            let count = root_dtype
                .as_struct_fields_opt()
                .map_or(1, |fields| fields.nfields());
            if last.0 >= count {
                vortex_bail!(
                    "projection ordinal {} out of bounds for {count} fields",
                    last.0
                );
            }
        }
        let masks = cols.to_field_masks(root_dtype);
        Self::project_masks(root_dtype, &masks)
    }
}

fn build_projection_expr(
    dtype: &DType,
    masks: &[FieldMask],
    child: Expression,
    depth: usize,
) -> VortexResult<Expression> {
    if masks.iter().any(FieldMask::matches_all) {
        return Ok(child);
    }
    match dtype {
        DType::Struct(sf, nullability) => {
            let indices = FieldMaskOps::resolve_struct_indices(dtype, masks);
            let mut all_flat = true;
            for &idx in &indices {
                if let Some(name) = sf.field_name(idx) {
                    let sub = FieldMaskOps::step(masks, &Field::Name(name.clone()));
                    if !sub.iter().any(FieldMask::matches_all) {
                        all_flat = false;
                        break;
                    }
                }
            }
            if all_flat {
                let names: FieldNames = indices
                    .iter()
                    .filter_map(|&idx| sf.field_name(idx).cloned())
                    .collect();
                return Ok(select(names, child));
            }
            let mut entries = Vec::with_capacity(indices.len());
            for idx in indices {
                if let (Some(name), Some(ft)) = (sf.field_name(idx), sf.field_by_index(idx)) {
                    let sub = FieldMaskOps::step(masks, &Field::Name(name.clone()));
                    let field_child = get_item(name.clone(), child.clone());
                    let sub_expr = build_projection_expr(&ft, &sub, field_child, depth + 1)?;
                    entries.push((name.clone(), sub_expr));
                }
            }
            let packed = pack(entries, Nullability::NonNullable);
            if nullability.is_nullable() {
                Ok(mask(packed, is_not_null(child)))
            } else {
                Ok(packed)
            }
        }
        DType::List(elem, _) => {
            let sub = FieldMaskOps::step(masks, &Field::ElementType);
            if sub.is_empty() || sub.iter().any(FieldMask::matches_all) {
                return Ok(child);
            }
            let param_name = FieldName::from(format!("__scandal_elem_{depth}"));
            let body = build_projection_expr(elem, &sub, var(param_name.clone()), depth + 1)?;
            let lambda = Lambda::new([param_name], body)?;
            Ok(list_transform(child, lambda))
        }
        _ => Ok(child),
    }
}

// --- The ONLY 7 traits in the entire engine (strictly at format/storage plug-in seams) ---

pub trait LeafNode: Send + Sync + fmt::Debug + 'static {
    fn row_count(&self) -> u64;
    fn dtype(&self) -> &DType;
    fn seekable_granularity(&self) -> SeekGranularity {
        SeekGranularity::Row
    }
    /// Format-supplied split alignment and cost hints for [`crate::split::Splitter`].
    fn split_advice(&self) -> SplitAdvice {
        let interior_cost = if self.seekable_granularity() == SeekGranularity::RowGroup {
            SplitCost::Expensive
        } else {
            SplitCost::Cheap
        };
        SplitAdvice {
            interior_cost,
            ..SplitAdvice::default()
        }
    }
    /// Natively slices this leaf to local row range `_rows` (`0..self.row_count()`), avoiding
    /// a `WindowedLeaf` wrapper when `Some` is returned.
    fn slice_window(&self, _rows: Range<u64>) -> Option<Arc<dyn LeafNode>> {
        None
    }
    /// Returns `true` when full-span (`0..morsel_rows`) evaluation on compressed data followed by
    /// mask intersection is preferred over pre-filtering rows before decode (e.g. whole-segment
    /// compressed leaves like Vortex `FlatLayout`), independent of `Splitter` row sub-splittability.
    fn prefers_full_span_eval(&self) -> bool {
        self.seekable_granularity() == SeekGranularity::RowGroup
    }
    /// Whether every nonempty selection uses the same fixed inputs.
    /// A direct projection may register these on the issuer. Opt in only
    /// when `reads` appends predeclared inputs in constant time, without
    /// inspecting row ranges, parsing metadata or planning page accesses.
    fn has_fixed_inputs(&self) -> bool {
        false
    }
    /// Append the physical inputs needed to decode `rows`. Describe each
    /// required buffer with a fetch. Scan, Merge and Probe ignore hints here,
    /// even when a hint names the same target and placement as a fetch.
    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>);
    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef>;
    /// Optional compressed/sorted key probe returning surviving row ordinals within this leaf.
    fn probe_sorted(
        &self,
        _keys: &KeySlice<'_>,
        _order: &SortOrder,
        _bufs: &ReadBuffers,
    ) -> Option<VortexResult<RowSet>> {
        None
    }
    /// Optional physical storage identity for KV caching (`None` disables KV cache on this leaf).
    fn cache_identity(&self) -> Option<crate::cache::PlanCacheIdentity> {
        None
    }
}

impl dyn LeafNode {
    /// Filter only this leaf's additions before pricing, cache lookup or
    /// deduplication. A hint must never strengthen a fetch's alignment or
    /// retention requirements. The planner can still speculate on fetches.
    pub(crate) fn collect_fetches(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        let start = out.len();
        self.reads(rows, out);
        out.extract_if(start.., |req| !req.intent.delivers_completion())
            .for_each(drop);
    }
}

/// Pre-expansion pruning decision returned by [`LazyNode::prune`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum PruneDecision {
    /// Fragment may contain matching rows and must be expanded.
    #[default]
    MayMatch,
    /// Fragment is provably falsified by the request and can be skipped without calling `expand`.
    CannotMatch,
}

/// Request-independent metadata discovery. Loading must preserve the node's
/// schema, physical row identity and expansion scope. The returned node may
/// refine an estimate but must not offer another metadata load.
pub trait MetadataSource: Send + Sync + fmt::Debug {
    fn load<'a>(
        &'a self,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>>;
}

/// Which descendants share capacity with a lazy operation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ExpansionScope {
    /// Hold a permit through the last descendant. Conservative for eager work.
    #[default]
    Independent,
    /// Refine an enclosing operation without acquiring another permit.
    Inherited,
    /// Publish independently admitted children and release provisional capacity.
    /// Any permit inherited from an ancestor remains in force.
    Container,
}

impl ExpansionScope {
    pub(crate) fn needs_expansion_permit(self) -> bool {
        self != Self::Inherited
    }
}

/// A part of a plan not planned yet: a file, a directory of files, a table, or a sub-layout of
/// one, which plans itself when the scan reaches it.
///
/// A node answers plan-time questions from metadata already in memory (row count, type,
/// whole-node aggregates through [`Self::exact_summary`]). [`Self::expand`] plans the node for
/// one request's [`ExpansionRequest`], reading what metadata it needs.
pub trait LazyNode: Send + Sync + fmt::Debug + 'static {
    /// Stable capacity boundary for the ordinary expansion path.
    fn expansion_scope(&self) -> ExpansionScope {
        ExpansionScope::Independent
    }

    /// Optional discovery before request-specific expansion. Loading may suspend.
    /// Callers can skip this shortcut, so [`Self::expand`] must also work directly.
    fn metadata_source(&self) -> Option<&dyn MetadataSource> {
        None
    }

    /// Already available children in this exact physical domain, including
    /// schema and visibility. Publishing them releases only provisional capacity.
    /// Wrappers must adapt the plan or decline this shortcut.
    fn resident_plan(&self) -> Option<&Arc<Plan>> {
        None
    }

    /// Whether this node can translate externally supplied root-relative deletes.
    /// Capacity ownership alone gives no such guarantee.
    fn accepts_root_deletes(&self) -> bool {
        false
    }

    /// Like [`FieldSource::preview_reads`], without expansion. Only return
    /// targets already bound to this scan's host and physical row domain.
    fn preview_reads(
        &self,
        _field: FieldOrdinal,
        _row_count: u64,
        _rows: &RowSet,
    ) -> Option<ReadPreview> {
        None
    }

    /// Can this node be shared by unrelated scans on independent hosts?
    /// Opt in only for physical metadata whose expansions bind object ids in
    /// the supplied I/O context. Nodes capturing a request, callback or scheduler
    /// slot must retain the default.
    fn is_reusable_metadata(&self) -> bool {
        false
    }

    /// One resident observation of physical rows before deletes. Unopened
    /// files may estimate their extent. Only an exact domain supplies
    /// positions, even when a live aggregate count is available.
    fn row_domain(&self) -> crate::RowDomain;

    /// Certifies that every expansion preserves every physical row in
    /// its original position. Only used with an exact extent. Nodes that
    /// may prune, select or delete rows internally must leave this false.
    /// Outer visibility masks still apply.
    fn proves_all_rows_visible(&self) -> bool {
        false
    }

    /// The node's rows, a struct.
    fn dtype(&self) -> &DType;
    /// Answers an aggregate over the node's live rows (`min`, `max`, `null_count`, `count`, ...)
    /// as a partial state from metadata, or `None` when metadata cannot answer it exactly.
    fn exact_summary(&self, _req: &AggRequest) -> Option<Scalar> {
        None
    }
    /// Same exact answer as [`Self::exact_summary`], subject to a planning budget.
    /// Decline if this would inspect more than `max_summaries` summaries.
    /// Never open a child. The default leaves order-sensitive expressions
    /// in source order unless the physical type alone proves reordering safe.
    fn exact_summary_with_budget(
        &self,
        _request: &AggRequest,
        _max_summaries: usize,
    ) -> Option<Scalar> {
        None
    }
    /// Conservative inclusive bound over the live rows. Physical statistics
    /// over a superset remain valid after a selection or deletes.
    fn value_bound(&self, _request: &ValueBound) -> Option<Scalar> {
        None
    }

    /// As above, inspecting at most this many resident summaries and opening no children.
    fn value_bound_with_budget(
        &self,
        _request: &ValueBound,
        _max_summaries: usize,
    ) -> Option<Scalar> {
        None
    }

    /// Advisory physical statistic for ranking one subtree. Unlike
    /// [`Self::exact_summary`], this may describe a superset of the live rows.
    /// Use only resident metadata and decline if computing a hint would
    /// inspect more than `max_summaries` summaries. Never open a child.
    fn ranking_hint(&self, request: &MetadataRequest, max_summaries: usize) -> Option<Scalar> {
        match request {
            MetadataRequest::Exact(req) => self.exact_summary_with_budget(req, max_summaries),
            MetadataRequest::Bound(req) => self.value_bound_with_budget(req, max_summaries),
        }
    }

    /// Lightweight synchronous pre-expansion prune hook checked before calling [`Self::expand`].
    /// Returning [`PruneDecision::CannotMatch`] skips the entire fragment without performing I/O or
    /// constructing field tables/schema maps.
    fn prune(&self, _demand: &crate::format::SubtreeDemand) -> PruneDecision {
        PruneDecision::MayMatch
    }

    /// Whether the node keeps a membership index (such as a bloom filter) on top-level column
    /// `column`.
    fn has_membership_index(&self, _column: FieldOrdinal) -> bool {
        false
    }

    /// Plans the node for `request`, whose [`ExpansionRequest::demand_for`] carries what the scan
    /// still needs below this node (unsatisfied filters, output, field masks), registering the
    /// objects it reads on `io`'s scheduler.
    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>>;

    /// Locates the independently expandable pieces containing physical `rows` without I/O.
    /// Return each piece once, in increasing row order, with its exact range before deletes.
    /// The pieces must accept the node's row-address request directly. Return `None` when
    /// any row cannot be placed exactly or the node requires whole-plan expansion.
    fn locate_rows(&self, _rows: &[u64]) -> Option<Vec<PlanPart>> {
        None
    }

    /// Plans the node for `request` like [`Self::expand`], as parts placed in the node's
    /// physical row domain. Their ranges establish its exact extent in row order. Their plans,
    /// concatenated, are the node's plan. A host that addresses the node's rows (row addresses,
    /// row-ranged indexes, sorted runs) asks for this instead of looking inside the node.
    ///
    /// A node of pieces it plans independently (an Iceberg table's data files) returns one part
    /// per piece, at the prefix sums of their rows, an empty plan for each piece the request
    /// prunes. Returning `None` lets the planner use [Self::expand] as one
    /// part over an already known extent. A node with an estimate must supply
    /// exact ranges before pruning, including ranges for skipped pieces.
    fn expand_parts<'a>(
        &'a self,
        _request: &'a ExpansionRequest,
        _io: &'a mut IoContext<'_>,
    ) -> Option<BoxFuture<'a, VortexResult<Vec<PlanPart>>>> {
        None
    }

    /// Optional physical storage identity for KV caching (`None` disables KV cache on this lazy node).
    fn cache_identity(&self) -> Option<crate::cache::PlanCacheIdentity> {
        None
    }
}

/// A format directory with ordinal access to partitions. Accessors
/// describe resident metadata. Materialization constructs a descriptor
/// synchronously and can return a [`LazyNode`] for subsequent I/O.
/// A directory can expose its children before it knows their physical positions.
pub trait PartitionSource: Send + Sync + fmt::Debug + 'static {
    /// Opt in only for immutable descriptors reusable across independent
    /// executions. Every produced partition must bind resources at execution.
    fn is_reusable_metadata(&self) -> bool {
        false
    }

    /// These children are physical chunks of a single, already expanded input.
    /// A splitter can retain the sequence intact, and a host requesting one
    /// plan per input should see a single plan. Independent inputs keep false.
    fn is_chunk_sequence(&self) -> bool {
        false
    }

    /// Conservative admission hint. An overestimate can delay discovery but
    /// never determines physical boundaries or the number of input plans.
    fn may_need_expansion_permit(&self) -> bool {
        true
    }

    /// Total number of child plans (`0..partition_count()`).
    fn partition_count(&self) -> usize;

    /// Resident scheduling hints for a bounded set of physical children. Return
    /// one entry per requested ordinal, in request order, including repeats.
    /// Missing entries are unknown. Return None for an unsupported request.
    /// Do no I/O, child materialization or traversal of unrelated partitions.
    /// These answers never authorize filtering rows or returning aggregates.
    fn partition_ranking_hints(
        &self,
        _request: &MetadataRequest,
        _ordinals: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        None
    }

    /// Returns `true` if the sequence has zero children.
    fn is_empty(&self) -> bool {
        self.partition_count() == 0
    }

    /// Output `DType` of every child plan.
    fn dtype(&self) -> &DType;

    /// Resident, exact physical boundaries, when available. A wrapper
    /// preserving all physical positions can forward the underlying index.
    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        None
    }

    /// Certifies that opening these partitions without a runtime request
    /// preserves every physical position. This permits physical statistics
    /// and disjoint source references to be used before opening children.
    /// Sources that can prune partitions, apply deletes, or change visibility
    /// must keep the default. A positional index alone is insufficient.
    fn proves_all_rows_visible(&self) -> bool {
        false
    }

    /// A request-independent descriptor for the same physical child, if available.
    /// This is a cheap, repeatable lookup with no I/O. Returning a descriptor
    /// allows its metadata to be opened before a runtime request is chosen.
    /// It must retain all schema, visibility and row-domain obligations of
    /// [`Self::partition_plan`]. Wrappers that cannot do so leave this unavailable.
    fn partition_descriptor(&self, _ordinal: usize) -> Option<Arc<dyn LazyNode>> {
        None
    }

    /// Materializes child `idx` on demand, optionally narrowing with a runtime [`crate::format::SubtreeDemand`]
    /// (e.g. after parent zone pruning satisfied a conjunct or `Plan::Deleted` restricted rows).
    /// Passing `None` requests physical data without any request-specific substitutions.
    fn partition_plan(
        &self,
        idx: usize,
        demand: Option<&crate::format::SubtreeDemand>,
    ) -> VortexResult<Arc<Plan>>;
}

/// An exact index over a partition source, independent of request pruning.
/// Only use the index for positions. Resolve children on the original source
/// so wrappers can still apply projections, evidence and pruning.
pub trait PartitionRowIndex: PartitionSource {
    /// Total physical row count before pruning or deletes.
    fn row_count(&self) -> u64;

    /// Physical row range (`0..row_count()`) covered by child `idx`.
    ///
    /// Ranges MUST be contiguous, non-decreasing, and partition `0..row_count()`.
    fn partition_row_range(&self, idx: usize) -> Range<u64>;

    /// Binary-searches the child index containing `row` (`0..row_count()`).
    fn partition_index_at_row(&self, row: u64) -> Option<usize> {
        let n = self.partition_count();
        if n == 0 || row >= self.row_count() {
            return None;
        }
        let mut lo = 0usize;
        let mut hi = n;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.partition_row_range(mid).end <= row {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        (lo < n && self.partition_row_range(lo).contains(&row)).then_some(lo)
    }
}

/// Stateful, pre-prepared secondary-index probe bound to a single [`crate::compile::CompiledConjunct`].
///
/// Created once per `(SecondaryIndex, CompiledConjunct)` via [`SecondaryIndex::prepare_index`],
/// allowing bloom filters, roaring bitmaps, or inverted indexes to hash `EqSet` / `IN`-list keys
/// once instead of re-parsing the expression and re-hashing on every row group or morsel.
pub trait PreparedIndex: Send + Sync + fmt::Debug + 'static {
    /// Evaluates the prepared index over `row_range`.
    fn eval<'a>(
        &'a self,
        row_range: Range<u64>,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>>;
}

/// Batched zone-stat request passed to [`ZoneSource::bind_zone_stats`].
#[derive(Copy, Clone, Debug)]
pub struct ZoneStatRequest<'a> {
    pub input: &'a BoundExpression,
    pub agg: &'a AggregateFnRef,
    pub stat_dtype: &'a DType,
}

/// Evidence supplied in the physical row domain of the root plan. Core
/// binds a source only for a verified span, as that subtree becomes ready.
/// Binding must be synchronous and must not read payloads or enumerate the
/// rest of the root. Return None for uncovered spans. Source coordinates
/// start at zero within the supplied range.
pub trait RootIndex: Send + Sync + fmt::Debug + 'static {
    /// Describe evidence for precisely these absolute physical rows.
    /// The caller must verify this index belongs to the immutable root
    /// snapshot before registering it. A matching extent alone is insufficient.
    fn bind_physical_rows(self: Arc<Self>, rows: Range<u64>) -> Option<Arc<dyn SecondaryIndex>>;
}

/// An owned CPU evaluation over resident metadata. Return one column per
/// request, with one optional answer per selected physical zone in order.
pub type ResidentAggregates =
    Box<dyn FnOnce(&mut ExecutionCtx) -> VortexResult<Vec<Vec<Option<Scalar>>>> + Send>;

/// Statistics over a partition of the child’s physical row domain.
pub trait ZoneSource: Send + Sync + fmt::Debug + 'static {
    /// Return a cheap owned view when [Self::resident_zone_facts] supplies
    /// all statistics and aggregate partials. The default batch methods then
    /// acquire facts, validate boundaries and evaluate on the CPU executor.
    /// Share the same metadata and caches across views. Sources needing I/O
    /// or custom bindings should implement the corresponding callbacks.
    fn resident_snapshot(&self) -> Option<Arc<dyn ZoneSource>> {
        None
    }

    /// Offer substantial evaluation over already available inputs as an
    /// owned CPU operation. Do not issue reads, poll I/O or block in it.
    /// A source without a separate kernel may use the ordinary batch API.
    fn resident_aggregates(
        self: Arc<Self>,
        requests: &[AggRequest],
        live: &ZoneSelection,
    ) -> Option<ResidentAggregates> {
        Some(ZoneFacts::aggregate_job(
            self.resident_snapshot()?,
            requests,
            live,
        ))
    }

    /// Return the same partition as [Self::zone_bounds] when it is already
    /// part of the layout. Never decode metadata or allocate to supply it.
    /// Absence defers discovery and says nothing about the cost of the stats.
    fn known_zone_bounds(&self) -> Option<ZoneBounds> {
        None
    }

    /// Supports both fixed Vortex `rows_per_zone` and ragged Parquet `ColumnIndex` page spans.
    /// Root and field acquisition can discover this partition on compute.
    /// Keep subsequent access cheap. The default binder borrows resident
    /// facts on the driver. If obtaining facts or boundaries requires work,
    /// supply [Self::resident_snapshot] or override both binding methods.
    fn zone_bounds(&self) -> ZoneBounds;

    /// Restrict this source to a contiguous interval of its current rows.
    /// Return a fresh zero-based view that can still acquire its own evidence.
    /// Never fetch or decode anything here. By default a split can preserve
    /// only resident column facts, with exactness weakened on clipped edges.
    fn window(&self, _rows: Range<u64>) -> Option<Arc<dyn ZoneSource>> {
        None
    }

    /// Resident statistics for this exact layout snapshot, physical row mapping
    /// and input (None requests physical row counts). Never cache request masks,
    /// dynamic expressions or proofs here. A window or new zone partition must
    /// project its own facts, even if the number of zones did not change.
    /// Formats with asynchronous acquisition can still override the batch APIs.
    fn resident_zone_facts(
        &self,
        _input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        Ok(None)
    }

    /// Whether an ordered scan must explicitly request these physical
    /// boundaries. Clipping an interval preserves that requirement.
    fn requires_fine_zones(&self) -> bool {
        false
    }

    /// Optional, resident zone ranking hints for a directional bound or null
    /// count. Return one entry per requested zone in request order, with None
    /// for unknowns. Never use these hints to skip rows or answer aggregates.
    /// Implement this only if the requested entries can be accessed directly,
    /// even before zone discovery. Unknown ordinals must be safe to probe.
    /// Providers can delegate to [`ZoneFacts::zone_ranking_hints`](crate::compile::evidence::ZoneFacts::zone_ranking_hints).
    /// Scoring never polls `eval_aggregate` or requires discovery of all zones.
    fn zone_ranking_hints(
        &self,
        _req: &MetadataRequest,
        _zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        None
    }

    /// Binds an abstract `StatFn(input, agg)` request to an `N_zones`-length `ArrayRef`
    /// (`Ok(None)` when this statistic is unavailable, which safely binds to typed `NULL`).
    fn bind_zone_stat<'a>(
        &'a self,
        input: &'a BoundExpression,
        agg: &'a AggregateFnRef,
        stat_dtype: &'a DType,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Option<ArrayRef>>> {
        if let Some(source) = self.resident_snapshot() {
            let request = ZoneStatRequest {
                input,
                agg,
                stat_dtype,
            };
            let batch = ZoneFacts::bind_batch(source, &[request], io);
            return Box::pin(async move { Ok(batch.await?.pop().flatten()) });
        }
        Box::pin(async move {
            let Some(facts) = self.resident_zone_facts(Some(input))? else {
                return Ok(None);
            };
            let bounds = self.zone_bounds();
            if !io.inline_compute() {
                let input = input.clone();
                let agg = agg.clone();
                let stat_dtype = stat_dtype.clone();
                return io
                    .compute(move |_| {
                        if !facts.matches_bounds(&bounds) {
                            return Ok(None);
                        }
                        facts.bind(ZoneStatRequest {
                            input: &input,
                            agg: &agg,
                            stat_dtype: &stat_dtype,
                        })
                    })
                    .await;
            }
            if !facts.matches_bounds(&bounds) {
                return Ok(None);
            }
            facts.bind(ZoneStatRequest {
                input,
                agg,
                stat_dtype,
            })
        })
    }

    /// Batched variant of [`Self::bind_zone_stat`] that resolves all stat requests for a proof
    /// wave in one call. Return one entry per request, in order, using
    /// `None` where a column is unavailable. A length mismatch invalidates
    /// the batch because the remaining columns cannot be identified.
    ///
    /// An owned resident snapshot binds the entire batch in one job. Otherwise
    /// the default delegates sequentially to [`Self::bind_zone_stat`].
    fn bind_zone_stats<'a>(
        &'a self,
        requests: &'a [ZoneStatRequest<'a>],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
        if let Some(source) = self.resident_snapshot() {
            return ZoneFacts::bind_batch(source, requests, io);
        }
        Box::pin(async move {
            let mut out = Vec::with_capacity(requests.len());
            for req in requests {
                out.push(
                    self.bind_zone_stat(req.input, req.agg, req.stat_dtype, io)
                        .await?,
                );
            }
            Ok(out)
        })
    }

    /// Synchronous cache probe for a static zone proof (`falsify_proof` / `satisfy_proof`)
    /// matching [`Self::eval_proof_cached`]. Returns `Some(mask)` in O(1) when already cached.
    fn try_cached_proof(
        &self,
        _proof: &BoundExpression,
        _bounds: &ZoneBounds,
    ) -> Option<vortex_mask::Mask> {
        None
    }

    /// Optional source-level cached proof evaluation (e.g. evaluating a static `ZonedLayout`
    /// proof once across the entire file and slicing per morsel). Returning `Ok(None)` falls back
    /// to standard per-morsel `EvidenceEvaluator::eval_proof_uncached`.
    fn eval_proof_cached<'a>(
        &'a self,
        _proof: &'a BoundExpression,
        _bounds: &'a ZoneBounds,
        _io: &'a mut IoContext<'_>,
        _ctx: &'a mut vortex_array::ExecutionCtx,
    ) -> Option<BoxFuture<'a, VortexResult<Option<vortex_mask::Mask>>>> {
        None
    }

    /// Return one partial state per requested zone, in the order of
    /// [`ZoneSelection::ordinals`]. Use `None` for an unavailable state.
    /// Unrequested zones have no entry. The answer must contain exactly
    /// [`ZoneSelection::selected_count`] entries.
    fn eval_aggregate<'a>(
        &'a self,
        req: &'a AggRequest,
        live_zones: &'a ZoneSelection,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        if let Some(source) = self.resident_snapshot() {
            let job = ZoneFacts::aggregate_job(source, std::slice::from_ref(req), live_zones);
            let batch = io.compute(job);
            return Box::pin(async move { Ok(batch.await?.pop().unwrap_or_default()) });
        }
        Box::pin(async move {
            let facts = self.resident_zone_facts(req.input.as_ref())?;
            let bounds = facts.as_ref().map(|_| self.zone_bounds());
            let req = req.clone();
            let live = live_zones.clone();
            io.compute(move |_| {
                Ok(match (facts, bounds) {
                    (Some(facts), Some(bounds)) if facts.matches_bounds(&bounds) => {
                        facts.partials(&req, &live)
                    }
                    _ => vec![None; live.selected_count()],
                })
            })
            .await
        })
    }

    /// Batched variant of [`Self::eval_aggregate`] that evaluates multiple aggregate requests over
    /// `live_zones` in one call. Return one compact column per request, in request order.
    ///
    /// An owned resident snapshot evaluates the entire batch in one job. Otherwise
    /// the default delegates sequentially to [`Self::eval_aggregate`].
    fn eval_aggregates<'a>(
        &'a self,
        reqs: &'a [AggRequest],
        live_zones: &'a ZoneSelection,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        if let Some(source) = self.resident_snapshot() {
            return Box::pin(io.compute(ZoneFacts::aggregate_job(source, reqs, live_zones)));
        }
        Box::pin(async move {
            let mut out = Vec::with_capacity(reqs.len());
            for req in reqs {
                out.push(self.eval_aggregate(req, live_zones, io).await?);
            }
            Ok(out)
        })
    }

    /// Charge a predicate only for its own physical dependencies. Sources
    /// with one indivisible table share the same cost for every binding.
    /// A resident result must include all possible continuations.
    fn zone_stat_cost_for(&self, _columns: &ColumnSelection) -> Option<EvidenceCost> {
        self.zone_stat_cost()
    }

    /// Cost to acquire statistics for this source. Resident stats require no I/O.
    fn zone_stat_cost(&self) -> Option<EvidenceCost> {
        Some(EvidenceCost::InMemory)
    }
}

/// Predicate lookup bound to the exact snapshot and physical row mapping of
/// its child. Providers must preserve uncovered rows and return child-local
/// sets, irrespective of posting order or duplicates. A changed mapping
/// requires a new binding. Decline if snapshot or coordinates are uncertain.
pub trait SecondaryIndex: Send + Sync + fmt::Debug + 'static {
    /// Resident capability only. This does not authorize a probe or
    /// describe candidate rows.
    fn has_membership_index(&self, _column: FieldOrdinal) -> bool {
        false
    }

    /// Opt in to index lookups after file schema projection. Both cost and
    /// evaluation must resolve columns by name and type, never by request
    /// ordinal. The projection checks that referenced fields are unchanged
    /// and does not forward prepared indexes, statistics or cached proofs.
    fn supports_projected_index(&self) -> bool {
        false
    }

    /// Advertise a lookup only for predicates supported by this index. Statistics-only
    /// sources leave this absent so they never compete with a real acquisition.
    fn index_cost(&self, _predicate: &BoundExpression) -> Option<EvidenceCost> {
        None
    }

    /// Optional secondary-index lookup (`Bloom`, `Roaring` bitmap, `Tantivy` inverted index, etc.)
    /// scheduled alongside the filter data using the current backend profile.
    fn eval_index<'a>(
        &'a self,
        _conjunct: &'a BoundExpression,
        _row_range: Range<u64>,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
        Box::pin(async { Ok(IndexEvidence::Unknown) })
    }

    /// Prepares a reusable [`PreparedIndex`] for `conjunct` (including its pre-normalized
    /// [`crate::compile::EqSet`]), returning `Some((cost, prepared))` when an index applies.
    /// The cursor caches one result per source and conjunct. Concurrent misses
    /// may prepare independently, so callbacks must tolerate redundant calls.
    ///
    /// Returning `None` (the default) falls back to [`Self::index_cost`] + [`Self::eval_index`].
    fn prepare_index(
        &self,
        _conjunct: &crate::compile::CompiledConjunct,
    ) -> Option<(EvidenceCost, Box<dyn PreparedIndex>)> {
        None
    }
}

/// Physical reads for one whole field in the parent row domain. An empty
/// preview means no payload I/O. Return `None` when the cost is unknown.
#[derive(Debug)]
pub enum ReadPreview {
    /// Independently readable demand targets, eligible for bounded prefetch.
    Exact(Vec<IoRequest>),
    /// Price only. Expansion, dictionary sharing or finer indexes may change
    /// the actual targets. These requests must never be submitted.
    Estimate(Vec<IoRequest>),
}

/// A declarative group of colocated fields in a [`FieldSource`] that share physical storage
/// and can be fetched and decoded together in a single pass.
#[derive(Clone, Debug)]
pub struct FieldGroup {
    /// Top-level field indices within the parent [`FieldSource`] covered by this group.
    pub field_indices: Vec<usize>,
    /// One packed leaf over the parent rows producing a non-nullable `StructArray`.
    /// Its fields must match `field_indices` in order, name and dtype. The parent table
    /// supplies struct validity separately. Groups must be nonempty and disjoint.
    pub leaf: Arc<dyn LeafNode>,
}

pub trait FieldSource: Send + Sync + fmt::Debug + 'static {
    fn dtype(&self) -> &DType;
    /// Build ONLY projected field plans lazily (strictly O(K), never O(N) on 10,000-column tables).
    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>>;
    /// The decoded field's partition over these parent rows. This is the
    /// same source as on the field plan, addressed at its scalar root.
    /// A format may expose it before lowering a child, including for a
    /// packed path whose statistics include all ancestor nulls. Never
    /// open a field, read validity or wait for metadata to answer this.
    fn field_zones(&self, input: &BoundExpression, rows: u64) -> Option<Arc<dyn ZoneSource>> {
        // physical_field excludes nullable parents. A separate validity
        // lookup could discover a child just to ask an advisory question.
        let field = FieldMaskOps::physical_field(input, self.dtype())?;
        let plan = self.resident_field_plan(field)?;
        if plan.dtype() != input.dtype()
            || plan.row_domain().exact_rows() != Some(rows)
            || !plan.proves_all_rows_visible()
        {
            return None;
        }
        Some(Arc::clone(plan.zone_partition()?.1))
    }

    /// A previously materialized, independently readable whole field for cost estimation.
    /// Never lower fields or wait on a contended cache here. Group-only fields must
    /// return `None`. The caller uses the same row coordinates as [`Self::field_plans`].
    fn resident_field_plan(&self, _field: FieldOrdinal) -> Option<Arc<Plan>> {
        None
    }
    /// Price a physical field from resident metadata without lowering it,
    /// waiting on a cache, or performing I/O. Check the parent `row_count`
    /// against the field's window and retain the demand placement.
    fn preview_reads(
        &self,
        _field: FieldOrdinal,
        _row_count: u64,
        _rows: &RowSet,
    ) -> Option<ReadPreview> {
        None
    }
    /// Optional declarative colocated field groups for the requested `masks`.
    ///
    /// Formats with packed or colocated scalar fields can return one [`FieldGroup`] per physical
    /// group covering a subset of the requested fields so the scan engine fetches and decodes
    /// each group once instead of once per column. Fields not covered by any returned
    /// [`FieldGroup`] are resolved normally via [`FieldSource::field_plans`].
    fn field_groups(&self, _masks: &[FieldMask]) -> VortexResult<Vec<FieldGroup>> {
        Ok(Vec::new())
    }
    /// Optional struct-level validity plan (e.g. Vortex `StructLayout` `slot(0)`).
    fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
        Ok(None)
    }
    /// Optional cheap hint reporting the backing [`crate::io::ObjectId`]s for this table without
    /// calling [`FieldSource::field_plans`] on unprojected columns.
    fn object_ids(&self) -> Option<Vec<crate::io::ObjectId>> {
        None
    }
    /// Optional cheap hint reporting the [`SeekGranularity`] of this table without calling
    /// [`FieldSource::field_plans`] on `FieldOrdinal(0)`.
    fn seek_granularity(&self) -> Option<SeekGranularity> {
        None
    }
    /// Format-supplied split alignment and cost hints over demanded `masks`.
    fn split_advice(&self, _masks: &[FieldMask]) -> Option<SplitAdvice> {
        None
    }
    /// Optional physical storage identity for KV caching (`None` disables KV cache on this struct).
    fn cache_identity(&self) -> Option<crate::cache::PlanCacheIdentity> {
        None
    }
}

/// A terminal reader that can suspend between dependent reads and returns an array.
/// The array may hold primitive or nested values. Use [`LeafNode`] when the reads
/// are known before decoding, or [`LazyNode`] to expose a further plan.
/// Request I/O through [`IoContext`] and submit CPU work through [`IoContext::compute`].
pub trait AsyncLeafNode: Send + Sync + fmt::Debug + 'static {
    fn row_count(&self) -> u64;
    fn dtype(&self) -> &DType;

    /// Produce one value per selected row in row order, projected by `masks`.
    fn execute<'a>(
        &'a self,
        rows: &'a RowSet,
        masks: &'a [FieldMask],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<ArrayRef>>;

    /// Optional early payload filtering hook.
    ///
    /// When a filter conjunct references only this `AsyncLeafNode`, returning `Some(future)` allows
    /// the scan worker to evaluate `predicate` (bound to `self.dtype()`) against `rows` during
    /// Wave-1 filtering and return the surviving [`RowSet`] *before* decoding projected sibling
    /// columns.
    ///
    /// Returning `None` (the default) falls back to residual filtering during the project phase.
    fn eval_filter<'a>(
        &'a self,
        _rows: &'a RowSet,
        _predicate: &'a BoundExpression,
        _io: &'a mut IoContext<'_>,
    ) -> Option<BoxFuture<'a, VortexResult<RowSet>>> {
        None
    }
}

/// Pre-loaded 0-I/O delete representation exposed synchronously by a [`DeleteSource`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum PreloadedDeletes<'a> {
    /// Delete mask requires asynchronous I/O via [`DeleteSource::fetch_deleted`].
    Lazy,
    /// Pre-loaded set of **deleted** (excluded) row ordinals.
    Excluded(&'a RowSet),
    /// Pre-loaded set of **surviving** (included) row ordinals after stored deletes,
    /// avoiding $O(N)$ complement bitmaps across multi-million-row plans.
    Included(&'a RowSet),
}

pub trait DeleteSource: Send + Sync + fmt::Debug + 'static {
    /// Opt in only for immutable visibility data that can be reused by a new
    /// execution on a different scheduler. A captured object ID is not portable.
    fn is_reusable_metadata(&self) -> bool {
        false
    }

    /// Unified 0-I/O preloaded delete view (`Included`, `Excluded`, or `Lazy`).
    fn preloaded(&self) -> PreloadedDeletes<'_> {
        PreloadedDeletes::Lazy
    }
    fn fetch_deleted<'a>(
        &'a self,
        surviving: &'a RowSet,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>>;
    /// Optional 32-byte digest identifying this stored visibility mask for KV cache keys.
    ///
    /// Returning `None` (the default) fails closed on `Plan::Deleted::cache_identity()`, preventing
    /// un-fingerprinted delete masks from ever matching cached results.
    fn cache_digest(&self) -> Option<[u8; 32]> {
        None
    }
}

/// Options for [`TotalOrderFloatExtremum`] (`f32::total_cmp` / `f64::total_cmp` `MIN` and `MAX`).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct TotalOrderFloatOpts {
    /// `true` for IEEE-754 `totalOrder` `MAX` (`NaN` greatest), `false` for `MIN` (`-Inf` smallest).
    pub is_max: bool,
    /// `true` when input/output type is `Float32`, `false` for `Float64`.
    pub is_f32: bool,
}

impl fmt::Display for TotalOrderFloatOpts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}_{}",
            if self.is_max { "max" } else { "min" },
            if self.is_f32 { "f32" } else { "f64" }
        )
    }
}

/// Partial state for [`TotalOrderFloatExtremum`].
#[derive(Copy, Clone, Debug)]
pub enum TotalOrderFloatPartial {
    /// No non-null values observed yet.
    Empty,
    /// Best `f32` value observed so far under `f32::total_cmp`.
    F32(f32),
    /// Best `f64` value observed so far under `f64::total_cmp`.
    F64(f64),
}

/// Host `AggregateFnVTable` implementing Arrow / DataFusion / DuckDB IEEE-754 `totalOrder`
/// `MIN` and `MAX` (`-Inf < finite < -0.0 < +0.0 < +Inf < +NaN`).
#[derive(Clone, Debug)]
pub struct TotalOrderFloatExtremum;

impl TotalOrderFloatExtremum {
    fn update_f32(slot: &mut TotalOrderFloatPartial, v: f32, is_max: bool) {
        match slot {
            TotalOrderFloatPartial::Empty => *slot = TotalOrderFloatPartial::F32(v),
            TotalOrderFloatPartial::F32(cur) => {
                if (is_max && v.total_cmp(cur).is_gt()) || (!is_max && v.total_cmp(cur).is_lt()) {
                    *cur = v;
                }
            }
            TotalOrderFloatPartial::F64(cur) => {
                let vf = f64::from(v);
                if (is_max && vf.total_cmp(cur).is_gt()) || (!is_max && vf.total_cmp(cur).is_lt()) {
                    *cur = vf;
                }
            }
        }
    }

    fn update_f64(slot: &mut TotalOrderFloatPartial, v: f64, is_max: bool) {
        match slot {
            TotalOrderFloatPartial::Empty => *slot = TotalOrderFloatPartial::F64(v),
            TotalOrderFloatPartial::F64(cur) => {
                if (is_max && v.total_cmp(cur).is_gt()) || (!is_max && v.total_cmp(cur).is_lt()) {
                    *cur = v;
                }
            }
            TotalOrderFloatPartial::F32(cur) => {
                let cur64 = f64::from(*cur);
                let next = if (is_max && v.total_cmp(&cur64).is_gt())
                    || (!is_max && v.total_cmp(&cur64).is_lt())
                {
                    v
                } else {
                    cur64
                };
                *slot = TotalOrderFloatPartial::F64(next);
            }
        }
    }
}

impl AggregateFnVTable for TotalOrderFloatExtremum {
    type Options = TotalOrderFloatOpts;
    type Partial = TotalOrderFloatPartial;

    fn id(&self) -> AggregateFnId {
        static ID: CachedId = CachedId::new("scandal.total_order_float_extremum");
        *ID
    }

    fn serialize(&self, options: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(Some(vec![
            u8::from(options.is_max),
            u8::from(options.is_f32),
        ]))
    }

    fn deserialize(
        &self,
        metadata: &[u8],
        _session: &VortexSession,
    ) -> VortexResult<Self::Options> {
        if metadata.len() != 2 {
            vortex_bail!(
                "invalid TotalOrderFloatOpts metadata length {}",
                metadata.len()
            );
        }
        Ok(TotalOrderFloatOpts {
            is_max: metadata[0] != 0,
            is_f32: metadata[1] != 0,
        })
    }

    fn return_dtype(&self, options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        match input_dtype {
            DType::Primitive(PType::F32, _) if options.is_f32 => {
                Some(DType::Primitive(PType::F32, Nullability::Nullable))
            }
            DType::Primitive(PType::F32 | PType::F64, _) => Some(DType::Primitive(
                if options.is_f32 {
                    PType::F32
                } else {
                    PType::F64
                },
                Nullability::Nullable,
            )),
            _ => None,
        }
    }

    fn partial_dtype(&self, options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        self.return_dtype(options, input_dtype)
    }

    fn empty_partial(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
    ) -> VortexResult<Self::Partial> {
        Ok(TotalOrderFloatPartial::Empty)
    }

    fn partial_from_scalar(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        scalar: &Scalar,
    ) -> VortexResult<Self::Partial> {
        if scalar.is_null() {
            return Ok(TotalOrderFloatPartial::Empty);
        }
        let prim = scalar
            .as_primitive_opt()
            .ok_or_else(|| vortex_err!("expected float scalar, got {}", scalar.dtype()))?;
        match prim.pvalue() {
            Some(PValue::F32(v)) => Ok(if args.options.is_f32 {
                TotalOrderFloatPartial::F32(v)
            } else {
                TotalOrderFloatPartial::F64(f64::from(v))
            }),
            #[expect(clippy::cast_possible_truncation)]
            Some(PValue::F64(v)) => Ok(if args.options.is_f32 {
                TotalOrderFloatPartial::F32(v as f32)
            } else {
                TotalOrderFloatPartial::F64(v)
            }),
            other => vortex_bail!("expected f32/f64 pvalue, got {other:?}"),
        }
    }

    fn merge_partials(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        mut first: Self::Partial,
        second: Self::Partial,
    ) -> VortexResult<Self::Partial> {
        match second {
            TotalOrderFloatPartial::Empty => {}
            TotalOrderFloatPartial::F32(v) => Self::update_f32(&mut first, v, args.options.is_max),
            TotalOrderFloatPartial::F64(v) => Self::update_f64(&mut first, v, args.options.is_max),
        }
        Ok(first)
    }

    #[expect(clippy::cast_possible_truncation)]
    fn to_scalar(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        let ptype = if args.options.is_f32 {
            PType::F32
        } else {
            PType::F64
        };
        match *partial {
            TotalOrderFloatPartial::Empty => {
                Ok(Scalar::null(DType::Primitive(ptype, Nullability::Nullable)))
            }
            TotalOrderFloatPartial::F32(v) => Ok(if args.options.is_f32 {
                Scalar::primitive(v, Nullability::Nullable)
            } else {
                Scalar::primitive(f64::from(v), Nullability::Nullable)
            }),
            TotalOrderFloatPartial::F64(v) => Ok(if args.options.is_f32 {
                Scalar::primitive(v as f32, Nullability::Nullable)
            } else {
                Scalar::primitive(v, Nullability::Nullable)
            }),
        }
    }

    fn is_saturated(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        _partial: &Self::Partial,
    ) -> bool {
        false
    }

    fn accumulate(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        partial: &mut Self::Partial,
        batch: &Columnar,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let col_arr = match batch {
            Columnar::Canonical(c) => c.clone().into_array(),
            Columnar::Constant(c) => c.clone().into_array(),
        };
        let len = col_arr.len();
        if len == 0 {
            return Ok(());
        }
        let valid_mask = col_arr.validity()?.execute_mask(len, ctx)?;
        let all_valid = valid_mask.all_true();
        let prim = col_arr.execute::<PrimitiveArray>(ctx)?;
        let is_max = args.options.is_max;
        match prim.ptype() {
            PType::F32 => {
                for (idx, &v) in prim.as_slice::<f32>().iter().enumerate() {
                    if all_valid || valid_mask.value(idx) {
                        if args.options.is_f32 {
                            Self::update_f32(partial, v, is_max);
                        } else {
                            Self::update_f64(partial, f64::from(v), is_max);
                        }
                    }
                }
            }
            #[expect(clippy::cast_possible_truncation)]
            PType::F64 => {
                for (idx, &v) in prim.as_slice::<f64>().iter().enumerate() {
                    if all_valid || valid_mask.value(idx) {
                        if args.options.is_f32 {
                            Self::update_f32(partial, v as f32, is_max);
                        } else {
                            Self::update_f64(partial, v, is_max);
                        }
                    }
                }
            }
            other => vortex_bail!("unexpected ptype {other} for TotalOrderFloatExtremum"),
        }
        Ok(())
    }

    fn finalize(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        states: ArrayRef,
    ) -> VortexResult<ArrayRef> {
        Ok(states)
    }

    fn finalize_scalar(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        self.to_scalar(args, partial)
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::buffer::BufferHandle;
    use vortex_buffer::{Alignment, ByteBuffer};

    use super::*;
    use crate::io::{ByteRead, FetchPriority, IoIntent, IoRequest, ObjectId, ReadTarget};

    #[test]
    fn carried_buffer_is_replaced_by_stronger_alignment() {
        let alignment = Alignment::of::<u64>();
        let bytes = ByteBuffer::copy_from_aligned([0; 9], alignment);
        let weak = ReadTarget::new(ObjectId(1), ByteRead::range(0, 8));
        let strong = ReadTarget::new(ObjectId(1), ByteRead::range_aligned(0, 8, alignment));
        let req = IoRequest::new(strong, IoIntent::Fetch(FetchPriority::Normal));
        // The pointer happens to be aligned, but the handle makes no such guarantee.
        let mut lucky = ReadBuffers::from_entries(vec![(
            weak,
            BufferHandle::new_host(bytes.slice_unaligned(..8)),
        )]);
        assert!(lucky.get_request(&req).is_none());
        assert!(!lucky.satisfies_request(&req));
        assert!(!lucky.ensure_subrange_entry(&req));

        for padding in [0, READ_BUFFERS_SORT_THRESHOLD] {
            let mut entries = vec![(weak, BufferHandle::new_host(bytes.slice_unaligned(1..)))];
            entries.extend((1..=padding).map(|i| {
                let target = ReadTarget::new(ObjectId(1), ByteRead::range(i as u64 * 8, 8));
                (target, BufferHandle::new_host(bytes.slice(..8)))
            }));
            let carried = ReadBuffers::from_entries(entries);
            assert!(!carried.satisfies_request(&req));
            let fetched =
                ReadBuffers::from_entries(vec![(strong, BufferHandle::new_host(bytes.slice(..8)))]);
            for mut bufs in [
                carried.clone().merged(fetched.clone()),
                fetched.merged(carried),
            ] {
                assert_eq!(bufs.total_bytes(), (padding + 1) * 8);
                assert!(bufs.satisfies_request(&req));
                assert!(bufs.ensure_subrange_entry(&req));
                assert!(
                    bufs.get(&weak)
                        .and_then(BufferHandle::as_host_opt)
                        .is_some_and(|host| alignment.is_ptr_aligned(host.as_ptr()))
                );
            }
        }
    }

    #[test]
    fn read_buffers_satisfies_request_enclosing_range() {
        let obj = ObjectId(1);
        let other_obj = ObjectId(2);
        let parent_req = IoRequest::new(
            ReadTarget::new(
                obj,
                ByteRead::range_aligned(100, 64, Alignment::of::<u64>()),
            ),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        let mut bufs = ReadBuffers::from_entries(vec![(
            parent_req.target,
            BufferHandle::new_host(ByteBuffer::copy_from_aligned(
                [0; 64],
                Alignment::of::<u64>(),
            )),
        )]);

        let exact = IoRequest::new(
            ReadTarget::new(obj, ByteRead::range(100, 64)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        assert!(bufs.satisfies_request(&exact));

        let inner = IoRequest::new(
            ReadTarget::new(obj, ByteRead::range(110, 16)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        assert!(bufs.satisfies_request(&inner));
        // A covering buffer's alignment does not apply at arbitrary offsets.
        assert_eq!(
            bufs.slice_range(obj, 110..126).as_deref(),
            Some(&[0; 16][..])
        );
        assert!(bufs.ensure_subrange_entry(&inner));
        assert_eq!(bufs.get(&inner.target).map(|b| b.len()), Some(16));

        let aligned_inner = IoRequest::new(
            ReadTarget::new(
                obj,
                ByteRead::range_aligned(110, 16, Alignment::of::<u64>()),
            ),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        assert!(!bufs.satisfies_request(&aligned_inner));
        assert!(!bufs.ensure_subrange_entry(&aligned_inner));

        let oob = IoRequest::new(
            ReadTarget::new(obj, ByteRead::range(150, 32)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        assert!(!bufs.satisfies_request(&oob));
        assert!(!bufs.ensure_subrange_entry(&oob));

        let wrong_obj = IoRequest::new(
            ReadTarget::new(other_obj, ByteRead::range(110, 16)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        assert!(!bufs.satisfies_request(&wrong_obj));
        assert!(!bufs.ensure_subrange_entry(&wrong_obj));
    }
}
