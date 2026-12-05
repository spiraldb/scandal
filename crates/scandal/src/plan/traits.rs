//! The 6 plain dyn-compatible plug-in traits and plan-facing descriptor types.

use std::borrow::Cow;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::ArrayRef;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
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
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
pub use vortex_array::dtype::{Field, FieldMask, FieldName, FieldPath, FieldPathSet};
pub use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_error::{VortexResult, vortex_bail};

pub use crate::io::IoRequest;
use crate::io::{IoScheduler, IoScope, IoSession, ReadTarget};
pub use crate::kernel::{RowSet, SortOrder};
use crate::morsel::{CanonicalSlots, ColumnCache};
use crate::plan::Plan;

/// Identifier for shared dictionary values across morsels.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct ShareId(pub u64);

/// Dense compile-time slot identifier (`0..K`) assigned to each referenced [`FieldPath`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SlotId(pub usize);

/// Column / field ordinal within a `FieldTable`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FieldId(pub usize);

/// Seek granularity supported by a `LeafNode`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SeekGranularity {
    Row,
    RowGroup,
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
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ColMaskInner {
    All,
    Indices(Vec<FieldId>),
    Masks(Vec<FieldMask>),
}

/// Plan-facing column / nested-path projection selector.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColMask(ColMaskInner);

impl ColMask {
    /// Selects all columns.
    #[must_use]
    pub fn all() -> Self {
        Self(ColMaskInner::All)
    }

    /// Creates a sorted, deduplicated `ColMask` from top-level `ids`.
    #[must_use]
    pub fn from_indices(mut ids: Vec<FieldId>) -> Self {
        ids.sort_unstable();
        ids.dedup();
        Self(ColMaskInner::Indices(ids))
    }

    /// Creates a `ColMask` from explicit [`FieldMask`]s (supporting arbitrary-depth nested paths).
    #[must_use]
    pub fn from_masks(masks: Vec<FieldMask>) -> Self {
        if masks.iter().any(FieldMask::matches_all) {
            Self(ColMaskInner::All)
        } else {
            Self(ColMaskInner::Masks(masks))
        }
    }

    /// Creates a `ColMask` from exact [`FieldPath`]s (e.g. `field_path!(user.address.zip)`).
    #[must_use]
    pub fn from_paths(paths: impl IntoIterator<Item = FieldPath>) -> Self {
        let masks: Vec<FieldMask> = paths.into_iter().map(FieldMask::Exact).collect();
        Self::from_masks(masks)
    }

    /// Returns `true` if all columns are selected.
    #[must_use]
    pub fn is_all(&self) -> bool {
        matches!(self.0, ColMaskInner::All)
    }

    /// Returns the sorted, deduplicated field indices if represented as top-level `Indices`.
    #[must_use]
    pub fn indices(&self) -> Option<&[FieldId]> {
        match &self.0 {
            ColMaskInner::Indices(ids) => Some(ids),
            ColMaskInner::All | ColMaskInner::Masks(_) => None,
        }
    }

    /// Returns the explicit [`FieldMask`] slice if constructed from `FieldMask`s / `FieldPath`s.
    #[must_use]
    pub fn field_masks(&self) -> Option<&[FieldMask]> {
        match &self.0 {
            ColMaskInner::Masks(masks) => Some(masks),
            ColMaskInner::All | ColMaskInner::Indices(_) => None,
        }
    }

    /// Resolves this selector into a `Vec<FieldMask>` against `dtype` in $O(K)$.
    #[must_use]
    pub fn to_field_masks(&self, dtype: &DType) -> Vec<FieldMask> {
        match &self.0 {
            ColMaskInner::All => vec![FieldMask::All],
            ColMaskInner::Masks(masks) => masks.clone(),
            ColMaskInner::Indices(ids) => match dtype {
                DType::Struct(sf, _) => ids
                    .iter()
                    .filter_map(|id| sf.field_name(id.0))
                    .map(|name| FieldMask::Exact(FieldPath::from_name(name.clone())))
                    .collect(),
                _ => {
                    if ids.contains(&FieldId(0)) {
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
    pub fn contains(&self, id: FieldId) -> bool {
        match &self.0 {
            ColMaskInner::All => true,
            ColMaskInner::Indices(ids) => ids.binary_search(&id).is_ok(),
            ColMaskInner::Masks(masks) => !masks.is_empty(),
        }
    }

    /// Returns `true` if no columns/paths are selected.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        match &self.0 {
            ColMaskInner::All => false,
            ColMaskInner::Indices(ids) => ids.is_empty(),
            ColMaskInner::Masks(masks) => masks.is_empty(),
        }
    }
}

impl From<Vec<FieldMask>> for ColMask {
    fn from(masks: Vec<FieldMask>) -> Self {
        Self::from_masks(masks)
    }
}

impl From<&[FieldMask]> for ColMask {
    fn from(masks: &[FieldMask]) -> Self {
        Self::from_masks(masks.to_vec())
    }
}

impl From<FieldPathSet> for ColMask {
    fn from(set: FieldPathSet) -> Self {
        Self::from_paths(set)
    }
}

/// Plan-facing I/O context passed to async plug-in methods.
#[derive(Debug)]
pub struct IoCx<'a> {
    scheduler: &'a Arc<IoScheduler>,
    session: &'a mut IoSession,
    scope: Option<&'a IoScope>,
}

impl<'a> IoCx<'a> {
    /// Creates a new `IoCx`.
    #[must_use]
    pub fn new(
        scheduler: &'a Arc<IoScheduler>,
        session: &'a mut IoSession,
        scope: Option<&'a IoScope>,
    ) -> Self {
        Self {
            scheduler,
            session,
            scope,
        }
    }

    /// Returns the `IoScheduler`.
    #[must_use]
    pub fn scheduler(&self) -> &Arc<IoScheduler> {
        self.scheduler
    }

    /// Returns a mutable reference to the worker's `IoSession`.
    pub fn session_mut(&mut self) -> &mut IoSession {
        self.session
    }

    /// Returns the optional `IoScope`.
    #[must_use]
    pub fn scope(&self) -> Option<&IoScope> {
        self.scope
    }
}

/// Plan-facing read buffers passed to `LeafNode::decode` and `LeafNode::probe_sorted`.
#[derive(Clone, Debug, Default)]
pub struct ReadBuffers {
    entries: Vec<((ReadTarget, crate::io::MemoryPlacement), BufferHandle)>,
}

impl ReadBuffers {
    /// Creates an empty `ReadBuffers` handle.
    #[must_use]
    pub fn empty() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    /// Creates `ReadBuffers` from `(ReadTarget, BufferHandle)` entries (defaulting placement to `Host`).
    #[must_use]
    pub fn from_entries(entries: Vec<(ReadTarget, BufferHandle)>) -> Self {
        Self {
            entries: entries
                .into_iter()
                .map(|(t, b)| ((t, crate::io::MemoryPlacement::Host), b))
                .collect(),
        }
    }

    /// Creates `ReadBuffers` from `((ReadTarget, MemoryPlacement), BufferHandle)` entries.
    #[must_use]
    pub fn from_placed_entries(
        entries: Vec<((ReadTarget, crate::io::MemoryPlacement), BufferHandle)>,
    ) -> Self {
        Self { entries }
    }

    /// Consumes `ReadBuffers` into `(ReadTarget, BufferHandle)` entries.
    #[must_use]
    pub fn into_entries(self) -> Vec<(ReadTarget, BufferHandle)> {
        self.entries.into_iter().map(|((t, _), b)| (t, b)).collect()
    }

    /// Consumes `ReadBuffers` into `((ReadTarget, MemoryPlacement), BufferHandle)` entries.
    #[must_use]
    pub fn into_placed_entries(
        self,
    ) -> Vec<((ReadTarget, crate::io::MemoryPlacement), BufferHandle)> {
        self.entries
    }

    /// Looks up a buffer by `ReadTarget` (matching regardless of `Host` vs `Device` placement when
    /// unique, or preferring `Host` if both exist; use [`Self::get_placed`] for placement-exact lookup).
    #[must_use]
    pub fn get(&self, target: &ReadTarget) -> Option<&BufferHandle> {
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
        self.entries
            .iter()
            .find(|((t, p), _)| t == target && *p == placement)
            .map(|(_, b)| b)
    }

    /// Looks up a buffer matching an [`crate::io::IoRequest`] (matching both `target` and `placement()`).
    #[must_use]
    pub fn get_request(&self, req: &crate::io::IoRequest) -> Option<&BufferHandle> {
        self.get_placed(&req.target, req.placement())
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
}

/// Plan-facing evaluation context passed to `LeafNode::decode`.
#[derive(Debug)]
pub struct EvalCx<'a> {
    canonical_slots: &'a CanonicalSlots,
    col_cache: &'a mut ColumnCache,
}

impl<'a> EvalCx<'a> {
    /// Creates a new `EvalCx` with shared `CanonicalSlots` and morsel-local `ColumnCache`.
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
    Fixed { zone_len: u64, row_count: u64 },
    /// Ragged per-zone row ranges (e.g. Parquet `ColumnIndex` page spans).
    Ragged(Arc<[Range<u64>]>),
}

impl ZoneBounds {
    /// Returns the number of zones.
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::Fixed {
                zone_len,
                row_count,
            } => {
                if *zone_len == 0 || *row_count == 0 {
                    0
                } else {
                    usize::try_from(row_count.div_ceil(*zone_len)).unwrap_or(usize::MAX)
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
    pub fn range(&self, idx: usize) -> Option<Range<u64>> {
        match self {
            Self::Fixed {
                zone_len,
                row_count,
            } => {
                if *zone_len == 0 {
                    return None;
                }
                let start = u64::try_from(idx).ok()?.checked_mul(*zone_len)?;
                if start >= *row_count {
                    return None;
                }
                let end = start.saturating_add(*zone_len).min(*row_count);
                Some(start..end)
            }
            Self::Ragged(zones) => zones.get(idx).cloned(),
        }
    }
}

/// Boolean mask over zones in a `ZoneSource`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ZoneMask {
    pub live: Vec<bool>,
}

/// Statistic operation for `StatExpr`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum StatOp {
    Min,
    Max,
    NullCount,
    RowCount,
}

/// Statistic expression evaluated against a `ZoneSource`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct StatExpr {
    pub column: FieldId,
    pub op: StatOp,
}

/// Open Vortex v3 aggregate request evaluated by `Scan`, `LazyNode::summarize`, and `ZoneSource::eval_aggregate`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AggRequest {
    /// `None` for row-count (`COUNT(*)` — 0-I/O fast path);
    /// `Some(BoundExpression)` for column or arbitrary scalar-expression aggregates (e.g. `a * (1 - b)`).
    pub input: Option<BoundExpression>,
    /// Any Vortex built-in or host custom `AggregateFnVTable`.
    pub func: AggregateFnRef,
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

    /// Constructs an aggregate over top-level `field_id` of `root_dtype` (supporting both `DType::Struct`
    /// and single-column non-struct roots when `field_id == FieldId(0)`).
    pub fn top_field(
        root_dtype: &DType,
        field_id: FieldId,
        func: AggregateFnRef,
    ) -> VortexResult<Self> {
        match root_dtype {
            DType::Struct(sf, _) => {
                let Some(name) = sf.field_name(field_id.0) else {
                    vortex_bail!(
                        "FieldId({}) out of bounds for struct with {} fields",
                        field_id.0,
                        sf.nfields()
                    );
                };
                Self::column(root_dtype, &FieldPath::from_name(name.clone()), func)
            }
            other if field_id.0 == 0 => Ok(Self::root(other.clone(), func)),
            other => vortex_bail!(
                "FieldId({}) invalid for non-struct root dtype {other}",
                field_id.0
            ),
        }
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

    /// Input element `DType` fed into `self.func` (`DType::Null` for `COUNT(*)`).
    #[must_use]
    pub fn input_dtype(&self) -> DType {
        self.input
            .as_ref()
            .map_or(DType::Null, |e| e.dtype().clone())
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
        let mut cur = self.input.as_ref()?;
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

    /// Extracts the top-level `FieldId` when `self.input` is a pure column reference (`FieldId(idx)` on
    /// `DType::Struct`, or `FieldId(0)` on a non-struct single-column root).
    #[must_use]
    pub fn top_field_id(&self) -> Option<FieldId> {
        let fp = self.pure_field_path()?;
        let mut root = self.input.as_ref()?;
        while !root.is_root() {
            root = root.children().first()?;
        }
        match fp.parts() {
            [] => Some(FieldId(0)),
            [Field::Name(name), ..] => root.dtype().as_struct_fields_opt()?.find(name).map(FieldId),
            _ => None,
        }
    }

    /// Extracts minimal [`FieldMask`]s required to evaluate `self.input` on fallback morsels
    /// (empty for `COUNT(*)`, exact maximal `GetItem` paths for column/expression aggregates).
    #[must_use]
    pub fn referenced_field_masks(&self) -> Vec<FieldMask> {
        let Some(ref expr) = self.input else {
            return Vec::new();
        };
        let mut out = Vec::new();
        collect_bound_expr_masks(expr, &mut out);
        out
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

fn collect_bound_expr_masks(node: &BoundExpression, out: &mut Vec<FieldMask>) {
    let mut cur = node;
    let mut parts_rev = Vec::new();
    while let Some(name) = cur.as_opt::<GetItem>()
        && cur.children().len() == 1
    {
        parts_rev.push(Field::Name(name.clone()));
        cur = cur.child(0);
    }
    if cur.is_root() {
        if parts_rev.is_empty() {
            if !out.contains(&FieldMask::All) {
                out.clear();
                out.push(FieldMask::All);
            }
        } else if !out.contains(&FieldMask::All) {
            parts_rev.reverse();
            let mask = FieldMask::Exact(FieldPath::from(parts_rev));
            if !out.contains(&mask) {
                out.push(mask);
            }
        }
        return;
    }
    for child in node.children() {
        collect_bound_expr_masks(child, out);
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

/// Mutually exclusive output mode of a [`crate::scan::Scan`] (`Emit::Project` batches vs `Emit::Aggregate` scalars).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Emit {
    /// Emit projected row batches matching `Vec<FieldMask>` (upgraded to `BoundExpression` in Slice 4).
    Project(Vec<FieldMask>),
    /// Reduce surviving rows into open Vortex [`AggregateFnRef`] accumulators (with 0-I/O zone folding).
    Aggregate(Vec<AggRequest>),
}

impl Default for Emit {
    fn default() -> Self {
        Self::Project(vec![FieldMask::All])
    }
}

// --- The ONLY 6 traits in the entire engine (strictly at format/storage plug-in seams) ---

pub trait LeafNode: Send + Sync + fmt::Debug + 'static {
    fn row_count(&self) -> u64;
    fn dtype(&self) -> &DType;
    fn seekable_granularity(&self) -> SeekGranularity {
        SeekGranularity::Row
    }
    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>);
    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut EvalCx<'_>,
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
}

pub trait LazyNode: Send + Sync + fmt::Debug + 'static {
    fn row_count(&self) -> u64;
    fn dtype(&self) -> &DType;
    fn summarize(&self, _req: &AggRequest) -> Option<Scalar> {
        None
    }
    fn expand(
        &self,
        masks: &[FieldMask],
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Arc<Plan>>>;
}

pub trait ZoneSource: Send + Sync + fmt::Debug + 'static {
    /// Supports both fixed Vortex `zone_len` and ragged Parquet `ColumnIndex` page spans.
    fn zone_bounds(&self) -> ZoneBounds;
    /// Optional zero-I/O per-zone `ZoneStats` lookup enabling symbolic `FalsifyExpr` pruning and
    /// `SatisfyExpr` filter elision directly in `Worker::expand_scout`.
    fn zone_stats(
        &self,
        _zone_idx: usize,
        _col: FieldId,
    ) -> Option<Cow<'_, crate::compile::ZoneStats>> {
        None
    }
    /// Optional zero-I/O per-zone `ZoneStats` lookup by nested [`FieldPath`] (e.g. `user.address.zip`).
    /// Defaults single-segment top-level paths to [`Self::zone_stats`] via `root_dtype`.
    fn zone_stats_for_path(
        &self,
        zone_idx: usize,
        path: &FieldPath,
        root_dtype: Option<&DType>,
    ) -> Option<Cow<'_, crate::compile::ZoneStats>> {
        if let [Field::Name(name)] = path.parts()
            && let Some(DType::Struct(sf, _)) = root_dtype
            && let Some(idx) = sf.find(name)
        {
            return self.zone_stats(zone_idx, FieldId(idx));
        }
        None
    }
    fn eval_stat_expr(
        &self,
        expr: &StatExpr,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<ZoneMask>>;
    fn eval_aggregate(
        &self,
        req: &AggRequest,
        live_zones: &ZoneMask,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>>;
}

pub trait FieldTable: Send + Sync + fmt::Debug + 'static {
    fn dtype(&self) -> &DType;
    /// Build ONLY projected field plans lazily (strictly O(K), never O(N) on 10,000-column tables).
    fn fields(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>>;
    /// Optional struct-level validity plan (e.g. Vortex `StructLayout` `slot(0)`).
    fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
        Ok(None)
    }
}

pub trait NestedNode: Send + Sync + fmt::Debug + 'static {
    fn row_count(&self) -> u64;
    fn dtype(&self) -> &DType;
    fn execute(
        &self,
        rows: &RowSet,
        masks: &[FieldMask],
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<ArrayRef>>;
}

pub trait DeleteSource: Send + Sync + fmt::Debug + 'static {
    /// Pre-loaded selection mask if already in memory (0 I/O), else lazy post-pruning fetch.
    fn initial_mask(&self) -> Option<&RowSet> {
        None
    }
    fn fetch_deleted(
        &self,
        surviving: &RowSet,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>>;
}
