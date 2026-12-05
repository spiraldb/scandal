//! The 6 plain dyn-compatible plug-in traits and plan-facing descriptor types.

use std::borrow::Cow;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::ArrayRef;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, StructFields};
pub use vortex_array::dtype::{Field, FieldMask, FieldName, FieldPath, FieldPathSet};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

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

    /// Returns `true` if the given top-level field is included in this mask.
    #[must_use]
    pub fn contains(&self, id: FieldId) -> bool {
        match &self.0 {
            ColMaskInner::All => true,
            ColMaskInner::Indices(ids) => ids.binary_search(&id).is_ok(),
            ColMaskInner::Masks(_) => false,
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

/// Aggregate operation for `AggSpec`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum AggOp {
    Count,
    Sum,
    Min,
    Max,
}

/// Aggregate specification evaluated against a `ZoneSource`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct AggSpec {
    pub column: Option<FieldId>,
    pub op: AggOp,
}

/// Summary query passed to `LazyNode::summarize`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SummaryQuery {
    _private: (),
}

/// Summary result returned by `LazyNode::summarize` or `ZoneSource::eval_aggregate`.
#[derive(Clone, Debug, PartialEq)]
pub enum Summary {
    Fallback,
    ExactCount(u64),
    Scalar(Scalar),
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
    fn summarize(&self, _query: &SummaryQuery) -> Summary {
        Summary::Fallback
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
        agg: &AggSpec,
        live_zones: &ZoneMask,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Summary>>>;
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
