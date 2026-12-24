//! Physical plan sources and their public vocabulary.

pub use super::unnest::{UnnestNullHandling, UnnestSpec};
pub use super::zone_selection::ZoneSelection;
use crate::format::{ExpansionRequest, PlanPart};
pub use crate::io::IoRequest;
pub use crate::io::context::IoContext;
pub use crate::io::context::{BlockLookahead, OpeningBlocks};
pub use crate::io::read_buffers::ReadBuffers;
pub use crate::kernel::float_extremum::TotalOrderFloatPartial;
pub use crate::kernel::split_advice::{SeekGranularity, SplitAdvice, SplitCost};
pub use crate::kernel::{RowSet, SortOrder};
use crate::morsel::ColumnCache;
pub use crate::plan::aggregate::AggRequest;
pub use crate::plan::bounds::{LowerBound, UpperBound, ZoneBounds};
pub use crate::plan::emit::Emit;
pub use crate::plan::evidence::{
    BoundIndex, ConjunctSatisfaction, EvidenceCost, IndexEvidence, ResidentAggregates, RootIndex,
    SecondaryIndex, ZoneSource, ZoneStatRequest,
};
pub use crate::plan::fields::{
    BoundFieldExt, ColumnSelection, FieldMaskExt, FieldOrdinal, ShareId, masks_for_indices,
};
pub(crate) use crate::plan::fields::{BoundProjection, SlotId};
pub use crate::plan::float_extremum::{TotalOrderFloatExtremum, TotalOrderFloatOpts};
use crate::plan::{MetadataRequest, Plan, ValueBound};
use futures::future::BoxFuture;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use vortex_array::ArrayRef;
pub use vortex_array::aggregate_fn::{
    Accumulator, AccumulatorRef, AggregateArgs, AggregateDTypes, AggregateFn, AggregateFnId,
    AggregateFnRef, AggregateFnSatisfaction, AggregateFnVTable, AggregateFnVTableExt,
    DynAccumulator, EmptyOptions as AggregateEmptyOptions, NumericalAggregateOpts,
};
use vortex_array::dtype::DType;
pub use vortex_array::dtype::{Field, FieldMask, FieldName, FieldPath, FieldPathSet};
pub use vortex_array::expr::BoundExpression;
pub use vortex_array::scalar::NumericOperator;
use vortex_array::scalar::Scalar;
pub use vortex_array::scalar_fn::builtin::operators::{
    BooleanOperator, CompareMode as ScalarCompareMode, CompareOperator, FloatOrder,
};
pub use vortex_array::scalar_fn::{
    Arity, ChildName, EmptyOptions as ScalarEmptyOptions, ExecutionArgs, ScalarFnExecutionResult,
    ScalarFnId, ScalarFnVTable, ScalarFnVTableExt,
};
use vortex_error::{VortexResult, vortex_bail};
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

/// Plan-facing evaluation context passed to `LeafNode::decode`.
#[derive(Debug)]
pub struct DecodeContext<'a> {
    col_cache: &'a mut ColumnCache,
    shared_owner: bool,
}

impl<'a> DecodeContext<'a> {
    /// Creates a new `DecodeContext` with a morsel-local `ColumnCache`.
    #[must_use]
    pub fn new(col_cache: &'a mut ColumnCache) -> Self {
        Self {
            col_cache,
            shared_owner: false,
        }
    }

    /// Marks whether this decode is one sibling sub-window of a physical owner
    /// that Scandal split across multiple morsels.
    #[must_use]
    pub fn with_shared_owner(mut self, shared_owner: bool) -> Self {
        self.shared_owner = shared_owner;
        self
    }

    /// Returns `true` when Scandal split the enclosing physical owner across
    /// sibling sub-windows so formats may reuse decoded coarse segments.
    #[must_use]
    pub fn shared_owner(&self) -> bool {
        self.shared_owner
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

/// Whether leaf input discovery must run again before decode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadDiscovery {
    /// The declared fetches and resident buffers suffice for decode.
    Complete,
    /// Inspect the requested buffers on the next input discovery pass.
    Revisit,
    /// Revisit after the declared fetches. The additional target may then
    /// be needed. Only the operator may decide to prefetch it.
    Conditional(crate::io::ReadTarget),
}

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
    /// Append the physical inputs needed to decode `rows`, consulting any
    /// already-resident `buffers`. Describe each required buffer with a fetch.
    /// Scan, Merge and Probe ignore hints here, even when a hint names the same
    /// target and placement as a fetch.
    ///
    /// Revisit only when a missing fetch must complete to discover more inputs.
    /// If a possible follow-up range is already known, report it separately
    /// via [`ReadDiscovery::Conditional`] so it never gates the current wave.
    fn reads(
        &self,
        rows: &RowSet,
        buffers: &ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<ReadDiscovery>;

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
    pub(crate) fn collect_fetches(
        &self,
        rows: &RowSet,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<ReadDiscovery> {
        self.collect_fetches_with_buffers(rows, &ReadBuffers::empty(), out)
    }

    /// Filter only this leaf's additions using resident `buffers`.
    pub(crate) fn collect_fetches_with_buffers(
        &self,
        rows: &RowSet,
        buffers: &ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<ReadDiscovery> {
        let start = out.len();
        let discovery = self.reads(rows, buffers, out)?;
        out.extract_if(start.., |req| !req.intent.delivers_completion())
            .for_each(drop);
        // Check this leaf alone. Neither sibling reads nor hints can advance it.
        // An enclosing host range may still supply a missing exact entry later.
        if discovery != ReadDiscovery::Complete
            && out[start..]
                .iter()
                .all(|req| buffers.get_request(req).is_some())
        {
            vortex_bail!("Leaf requested a revisit without missing inputs");
        }
        Ok(discovery)
    }
}

/// Request-independent metadata discovery. Loading must preserve the node's
/// schema, physical row identity and expansion scope. The returned node may
/// refine an estimate but must not offer another metadata load.
pub(crate) trait MetadataSource: Send + Sync + fmt::Debug {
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

/// A column's physical sort order as certified by file or table metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnOrdering {
    /// Top-level column name.
    pub column: String,
    /// Physical sort direction and null ordering.
    pub order: SortOrder,
}

/// A part of a plan not planned yet: a file, a directory of files, a table, or a sub-layout of
/// one, which plans itself when the scan reaches it.
///
/// A node answers plan-time questions from metadata already in memory (row count, type,
/// whole-node aggregates through [`Self::metadata_query`]). [`Self::expand`] plans the node for
/// one request's [`ExpansionRequest`], reading what metadata it needs.
pub trait LazyNode: Send + Sync + fmt::Debug + std::any::Any + 'static {
    /// Stable capacity boundary for the ordinary expansion path.
    fn expansion_scope(&self) -> ExpansionScope {
        ExpansionScope::Independent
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

    /// Stable top-level field identities, in physical schema order, when
    /// supplied by the format. Requested only during explicit schema evolution.
    fn field_ids(&self) -> Option<Vec<Option<i32>>> {
        None
    }

    /// Optional physical sort order certified by resident metadata.
    ///
    /// Returns `None` unless the node's rows are provably ordered according to
    /// the returned lexicographic key sequence in their natural scan order.
    fn physical_ordering(&self) -> Option<Vec<ColumnOrdering>> {
        None
    }
    /// Answers a resident metadata query (exact aggregate summary or conservative value bound),
    /// optionally bounded to inspect at most `_max_summaries` resident summaries without opening
    /// children.
    fn metadata_query(
        &self,
        _req: &MetadataRequest,
        _max_summaries: Option<usize>,
    ) -> Option<Scalar> {
        None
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

impl dyn LazyNode {
    /// Optional crate-internal discovery before request-specific expansion.
    pub(crate) fn metadata_source(&self) -> Option<&dyn MetadataSource> {
        let any: &dyn std::any::Any = self;
        if let Some(unopened) = any.downcast_ref::<crate::format::UnopenedFile>() {
            return Some(unopened);
        }
        #[cfg(test)]
        {
            if let Some(source) =
                any.downcast_ref::<crate::scan::worker::tests::deferred::metadata::Source>()
            {
                return source.as_metadata_source();
            }
            if let Some(desc) =
                any.downcast_ref::<crate::scan::worker::tests::deferred::traversal::Descriptor>()
            {
                return Some(desc);
            }
        }
        None
    }

    /// Answers an aggregate over the node's live rows from resident metadata.
    #[must_use]
    pub fn exact_summary(&self, req: &AggRequest) -> Option<Scalar> {
        self.metadata_query(&MetadataRequest::Exact(req.clone()), None)
    }

    /// Answers an aggregate over the node's live rows subject to a `max_summaries` budget.
    #[must_use]
    pub fn exact_summary_with_budget(
        &self,
        req: &AggRequest,
        max_summaries: usize,
    ) -> Option<Scalar> {
        self.metadata_query(&MetadataRequest::Exact(req.clone()), Some(max_summaries))
    }

    /// Conservative inclusive bound over the live rows from resident metadata.
    #[must_use]
    pub fn value_bound(&self, req: &ValueBound) -> Option<Scalar> {
        self.metadata_query(&MetadataRequest::Bound(req.clone()), None)
    }

    /// Conservative inclusive bound over the live rows subject to a `max_summaries` budget.
    #[must_use]
    pub fn value_bound_with_budget(
        &self,
        req: &ValueBound,
        max_summaries: usize,
    ) -> Option<Scalar> {
        self.metadata_query(&MetadataRequest::Bound(req.clone()), Some(max_summaries))
    }

    /// Advisory physical statistic for ranking one subtree subject to a `max_summaries` budget.
    #[must_use]
    pub fn ranking_hint(&self, req: &MetadataRequest, max_summaries: usize) -> Option<Scalar> {
        self.metadata_query(req, Some(max_summaries))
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

pub trait FieldSource: Send + Sync + fmt::Debug + 'static {
    /// Original physical position of the first row, before pruning or deletes.
    fn file_row_offset(&self) -> Option<u64> {
        None
    }

    /// A leaf decoding actual values rather than dictionary codes, for row-dependent transforms.
    fn flat_field_leaf(&self, _field: FieldOrdinal) -> VortexResult<Option<Arc<dyn LeafNode>>> {
        Ok(None)
    }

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
        let field = input.physical_field(self.dtype())?;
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
    /// Whether lowering `field` via [`Self::field_plans`] may attach a per-field
    /// [`Plan::Indexed`] secondary index (either directly or on a nested child).
    ///
    /// Defaults conservatively to `true` unless [`Self::resident_field_plan`] is
    /// already a plain non-indexed leaf. Formats that never wrap per-field plans in
    /// `Plan::Indexed` (attaching indexes at the row-group/file level instead) override
    /// this to return `false` so resident [`Self::field_zones`] can avoid lowering
    /// unproved fields solely to check for secondary indexes.
    fn may_have_field_index(&self, field: FieldOrdinal) -> bool {
        !matches!(
            self.resident_field_plan(field).as_deref(),
            Some(Plan::Leaf(_) | Plan::AsyncLeaf(_) | Plan::Empty { .. })
        )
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

    /// Allow Scandal to evaluate predicates on fully decoded values from
    /// [`Self::execute`] before reading siblings. Split windows inherit this
    /// capability and intersect matches with their own local selection.
    fn supports_decoded_filter(&self) -> bool {
        false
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
