// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Shared per-query Scan v3 compilation and file-lowering helpers.
//!
//! Compiling a [`Blueprint`] (stats-pruning rewrites, conjunct ordering, zone-evidence column set,
//! and referenced split columns) depends only on the query's bound filter, emit target, and file
//! [`DType`]. Compiling it once per query — via [`VortexQueryPlan`] or [`VortexQueryPlanCache`] —
//! avoids repeating expression rewrites across hundreds of files or partitions in multi-file and
//! table-scan bridges.

use std::cmp::Ordering as CmpOrdering;
use std::collections::VecDeque;
use std::fmt;
use std::ops::Not as _;
use std::ops::Range;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use futures::FutureExt as _;
use futures::future::BoxFuture;
use parking_lot::RwLock;
use rustc_hash::{FxHashMap, FxHashSet};
use scandal::cache::{CanonicalFingerprint, PlanCacheIdentity};
use scandal::compile::{Blueprint, EvidenceEvaluator};
use scandal::io::{
    ByteRead, IoIntent, IoLimits, IoRequest, IoRequestId, IoScheduler, ObjectId, ObjectIdentity,
    ReadTarget,
};
use scandal::kernel::RowSet;
use scandal::plan::{
    AggRequest, DeleteSource, DynamicExprUpdates, Emit, EvidenceSource, Field, FieldId, FieldMask,
    FieldMaskOps, IoCx, LazyNode, Plan, PlanSequence, ScanQuery, ZoneMask,
};
use scandal::scan::PriorityOrder;
use vortex_array::VortexSessionExecute as _;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::expr::{BoundExpression, ExactBoundExpr};
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_file::{Footer, SegmentSpec, VortexFile};
use vortex_layout::LayoutRef;
use vortex_layout::segments::SegmentSource;
use vortex_scan::selection::Selection;
use vortex_session::VortexSession;

use crate::registry::{
    DecodedSegmentCache, VortexLowerCx, VortexLowererRegistry, VortexSharedState,
};
use crate::stats::VortexFileZoneSource;
use crate::{UnreachableSegmentSource, open_footer_sans_io};

static BUILTIN_REGISTRY: LazyLock<VortexLowererRegistry> =
    LazyLock::new(VortexLowererRegistry::with_builtins);

static GLOBAL_NEXT_SHARE_ID: LazyLock<Arc<AtomicU64>> =
    LazyLock::new(|| Arc::new(AtomicU64::new(1)));

/// Returns a process-wide monotonic `ShareId` counter so distinct files lowered into a shared
/// [`scandal::scan::Scan`] (e.g. multi-file `VortexLazyTableFile` scans) never assign
/// colliding `ShareId`s.
#[must_use]
pub(crate) fn global_next_share_id() -> Arc<AtomicU64> {
    Arc::clone(&GLOBAL_NEXT_SHARE_ID)
}

/// Returns a shared, process-wide builtin [`VortexLowererRegistry`] so per-file lowering does not
/// reallocate the lowerer table.
#[must_use]
pub fn builtin_lowerer_registry() -> &'static VortexLowererRegistry {
    &BUILTIN_REGISTRY
}

/// Static [`DeleteSource`] adapting a precomputed deleted-row or kept-row [`RowSet`] over a scan
/// window.
#[derive(Debug)]
enum SelectionDeleteSource {
    Deleted(RowSet),
    Keep(RowSet),
}

impl DeleteSource for SelectionDeleteSource {
    fn initial_mask(&self) -> Option<&RowSet> {
        match self {
            Self::Deleted(deleted) => Some(deleted),
            Self::Keep(_) => None,
        }
    }

    fn initial_keep(&self) -> Option<&RowSet> {
        match self {
            Self::Keep(keep) => Some(keep),
            Self::Deleted(_) => None,
        }
    }

    fn fetch_deleted(
        &self,
        surviving: &RowSet,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'static, VortexResult<RowSet>> {
        let deleted = match self {
            Self::Deleted(deleted) => deleted.clone(),
            Self::Keep(keep) => surviving.difference(keep),
        };
        Box::pin(async move { Ok(deleted) })
    }

    fn cache_digest(&self) -> Option<[u8; 32]> {
        Some(match self {
            Self::Deleted(deleted) => CanonicalFingerprint::delete_rowset_digest(deleted, false),
            Self::Keep(keep) => CanonicalFingerprint::delete_rowset_digest(keep, true),
        })
    }
}

/// Result of converting a Vortex [`Selection`] over a row window into a Scan v3 delete/keep summary.
#[derive(Debug)]
pub enum SelectionDeletes {
    /// Every row in the window is selected; no [`Plan::Deleted`] wrapper is needed.
    KeepAll,
    /// Every row in the window is excluded; the scan can short-circuit to empty immediately.
    Empty,
    /// Sparse surviving row indices in window-relative coordinates (`0..window_len`), avoiding an
    /// $O(N)$ negated bitmap allocation on multi-million-row files (e.g. DuckDB/DataFusion Top-K
    /// late materialization via `Selection::IncludeByIndex`).
    Keep(RowSet),
    /// Only a subset of rows is selected; wrap the lowered plan with [`Plan::Deleted`] using these
    /// window-relative deleted row indices.
    Deleted(RowSet),
}

impl SelectionDeletes {
    /// Returns `true` if every row in the window is kept with no selection wrapper needed.
    #[must_use]
    pub const fn is_keep_all(&self) -> bool {
        matches!(self, Self::KeepAll)
    }
}

/// Converts a Vortex [`Selection`] over `active_range` into a [`SelectionDeletes`] summary.
#[must_use]
pub fn selection_to_deletes(selection: &Selection, active_range: &Range<u64>) -> SelectionDeletes {
    if active_range.is_empty() {
        return SelectionDeletes::Empty;
    }
    match selection {
        Selection::All => SelectionDeletes::KeepAll,
        Selection::IncludeByIndex(indices) => {
            let slice = indices.as_ref();
            let lo = slice.partition_point(|&idx| idx < active_range.start);
            let hi = slice.partition_point(|&idx| idx < active_range.end);
            if lo >= hi {
                return SelectionDeletes::Empty;
            }
            let win_len = active_range.end - active_range.start;
            let count = u64::try_from(hi - lo).unwrap_or(u64::MAX);
            if count == win_len {
                return SelectionDeletes::KeepAll;
            }
            let local: Vec<u64> = slice[lo..hi]
                .iter()
                .map(|&idx| idx - active_range.start)
                .collect();
            SelectionDeletes::Keep(RowSet::from_indices(local))
        }
        _ => {
            let keep = selection.row_mask(active_range).mask().clone();
            if keep.all_false() {
                SelectionDeletes::Empty
            } else if keep.all_true() {
                SelectionDeletes::KeepAll
            } else {
                SelectionDeletes::Deleted(RowSet::from_mask(0, keep.not()))
            }
        }
    }
}

/// Compiled per-query Scan v3 blueprint and layout-lowering hints shared across every file and
/// partition in a multi-file or table scan.
#[derive(Debug, Clone)]
pub struct VortexQueryPlan {
    blueprint: Arc<Blueprint>,
    scan_query: Arc<ScanQuery>,
    skip_zone_evidence: bool,
    uses_zone_aggregates: bool,
    split_cols: Option<Arc<[FieldId]>>,
}

impl VortexQueryPlan {
    /// Compiles a [`VortexQueryPlan`] for `filter` and `emit` against `root_dtype`.
    #[must_use]
    pub fn compile(filter: Option<BoundExpression>, emit: Emit, root_dtype: &DType) -> Self {
        Self::from_blueprint(Arc::new(Blueprint::compile_emit(filter, emit)), root_dtype)
    }

    /// Compiles a [`VortexQueryPlan`] using `session` for extension `StatsRewriteRule` lookup
    /// (`falsify` / `satisfy`, e.g. `vortex-spatial` AABB pruning).
    #[must_use]
    pub fn compile_with_session(
        filter: Option<BoundExpression>,
        emit: Emit,
        root_dtype: &DType,
        session: &VortexSession,
    ) -> Self {
        Self::from_blueprint(
            Arc::new(Blueprint::compile_emit_with_session(filter, emit, session)),
            root_dtype,
        )
    }

    /// Compiles a projection [`VortexQueryPlan`] for `filter` and `projection` against `root_dtype`.
    #[must_use]
    pub fn compile_project(
        filter: Option<BoundExpression>,
        projection: BoundExpression,
        root_dtype: &DType,
    ) -> Self {
        Self::compile(filter, Emit::Project(projection), root_dtype)
    }

    /// Compiles a projection [`VortexQueryPlan`] using `session` for extension `StatsRewriteRule` lookup.
    #[must_use]
    pub fn compile_project_with_session(
        filter: Option<BoundExpression>,
        projection: BoundExpression,
        root_dtype: &DType,
        session: &VortexSession,
    ) -> Self {
        Self::compile_with_session(filter, Emit::Project(projection), root_dtype, session)
    }

    /// Derives layout-lowering hints from an already-compiled [`Blueprint`] and `root_dtype`.
    #[must_use]
    pub fn from_blueprint(blueprint: Arc<Blueprint>, root_dtype: &DType) -> Self {
        let mut base_query = ScanQuery::from_blueprint(&blueprint, root_dtype);
        if blueprint
            .conjuncts
            .iter()
            .any(|c| DynamicExprUpdates::new(&c.eval).is_some())
        {
            let filters = blueprint
                .conjuncts
                .iter()
                .map(|c| {
                    let snapped = Blueprint::snapshot_dynamic_expr(&c.eval);
                    if DynamicExprUpdates::new(&c.eval).is_some()
                        && snapped.is::<vortex_array::scalar_fn::builtin::literal::Literal>()
                    {
                        c.eval.clone()
                    } else {
                        snapped
                    }
                })
                .collect();
            base_query = base_query.with_filters(filters);
        }
        let scan_query = Arc::new(base_query);
        let uses_zone_aggregates = blueprint.uses_zone_aggregates();
        let has_zone_filter = blueprint.conjuncts.iter().any(|c| {
            c.falsify_proof.is_some()
                || c.satisfy_proof.is_some()
                || DynamicExprUpdates::new(&c.eval).is_some()
        }) || blueprint.compiled_unnest().is_some_and(|cu| {
            cu.elem_conjuncts.iter().any(|c| {
                c.falsify_proof.is_some()
                    || c.satisfy_proof.is_some()
                    || DynamicExprUpdates::new(&c.eval).is_some()
            })
        });
        let skip_zone_evidence = !has_zone_filter && !uses_zone_aggregates;
        let split_cols = blueprint.referenced_field_ids(root_dtype);
        let split_cols = (!split_cols.is_empty()).then(|| Arc::from(split_cols));
        Self {
            blueprint,
            scan_query,
            skip_zone_evidence,
            uses_zone_aggregates,
            split_cols,
        }
    }

    /// Returns the compiled [`Blueprint`].
    #[must_use]
    pub fn blueprint(&self) -> &Arc<Blueprint> {
        &self.blueprint
    }

    /// Returns the root [`ScanQuery`] compiled for this query plan.
    #[must_use]
    pub fn scan_query(&self) -> &ScanQuery {
        &self.scan_query
    }

    /// Returns the `Arc`-shared root [`ScanQuery`].
    #[must_use]
    pub const fn scan_query_arc(&self) -> &Arc<ScanQuery> {
        &self.scan_query
    }

    /// Returns the top-level columns inspected for natural chunk boundary splits.
    #[must_use]
    pub fn split_cols(&self) -> Option<&[FieldId]> {
        self.split_cols.as_deref()
    }

    /// Computes sorted natural row boundaries `[0, w0.end, ..., full_rows]` for `layout`,
    /// narrowing nested `Struct` and `List::elements` split inspection to this plan's referenced
    /// [`FieldMask`]s.
    pub fn natural_chunk_boundaries(
        &self,
        layout: &LayoutRef,
        shared_state: &VortexSharedState,
    ) -> VortexResult<Arc<[u64]>> {
        crate::natural_chunk_boundaries_with_masks(
            layout,
            self.split_cols(),
            Some(&self.scan_query.field_masks),
            shared_state,
        )
    }

    /// Configures a [`VortexLowerCx`] with this plan's split columns, zone-evidence hints,
    /// and [`ScanQuery`].
    #[must_use]
    pub fn configure_lower_cx<'a>(&self, cx: VortexLowerCx<'a>) -> VortexLowerCx<'a> {
        cx.with_target_morsel_rows(None)
            .with_split_cols(self.split_cols.clone())
            .with_skip_zone_evidence(self.skip_zone_evidence)
            .with_uses_zone_aggregates(self.uses_zone_aggregates)
            .with_scan_query(Some(Arc::clone(&self.scan_query)))
    }

    /// Lowers a [`LayoutRef`] using an explicit [`VortexLowererRegistry`] and optional runtime
    /// [`ScanQuery`] override (used by [`LazyNode::expand_query`] for late query pushdown).
    #[expect(clippy::too_many_arguments)]
    pub fn lower_layout_with_registry_and_query(
        &self,
        layout: &LayoutRef,
        segment_map: Arc<[SegmentSpec]>,
        registry: &VortexLowererRegistry,
        session: &VortexSession,
        segment_source: Arc<dyn SegmentSource>,
        object_id: ObjectId,
        row_range: Option<Range<u64>>,
        selection: SelectionDeletes,
        shared_state: Arc<VortexSharedState>,
        runtime_query: Option<Arc<ScanQuery>>,
    ) -> VortexResult<Arc<Plan>> {
        self.lower_layout_with_registry_query_and_identity(
            layout,
            segment_map,
            registry,
            session,
            segment_source,
            object_id,
            None,
            row_range,
            selection,
            shared_state,
            runtime_query,
        )
    }

    /// Lowers a [`LayoutRef`] with an explicit [`VortexLowererRegistry`], optional runtime
    /// [`ScanQuery`] override, and optional physical [`ObjectIdentity`] for KV caching.
    #[expect(clippy::too_many_arguments)]
    pub fn lower_layout_with_registry_query_and_identity(
        &self,
        layout: &LayoutRef,
        segment_map: Arc<[SegmentSpec]>,
        registry: &VortexLowererRegistry,
        session: &VortexSession,
        segment_source: Arc<dyn SegmentSource>,
        object_id: ObjectId,
        object_identity: Option<ObjectIdentity>,
        row_range: Option<Range<u64>>,
        selection: SelectionDeletes,
        shared_state: Arc<VortexSharedState>,
        runtime_query: Option<Arc<ScanQuery>>,
    ) -> VortexResult<Arc<Plan>> {
        if matches!(selection, SelectionDeletes::Empty)
            || runtime_query.as_deref().is_some_and(ScanQuery::is_empty)
        {
            return Ok(Arc::new(Plan::Concat {
                children: Vec::new(),
                row_count: 0,
                dtype: layout.dtype().clone(),
            }));
        }
        let file_rows = layout.row_count();
        let window = row_range.filter(|r| r.start != 0 || r.end < file_rows);
        let has_external_row_restriction =
            window.is_some() || !matches!(selection, SelectionDeletes::KeepAll);
        let effective_query = runtime_query.unwrap_or_else(|| Arc::clone(&self.scan_query));
        let final_query = if has_external_row_restriction && !effective_query.has_opaque_filters {
            Arc::new(
                effective_query
                    .as_ref()
                    .clone()
                    .with_has_opaque_filters(true),
            )
        } else {
            effective_query
        };
        let lower_cx = self
            .configure_lower_cx(VortexLowerCx::new(
                registry,
                segment_source,
                segment_map,
                session,
                object_id,
                global_next_share_id(),
            ))
            .with_scan_query(Some(final_query))
            .with_object_identity(object_identity)
            .with_window_and_state(window, shared_state);

        let mut plan = registry.lower(layout, &lower_cx)?;
        match selection {
            SelectionDeletes::KeepAll | SelectionDeletes::Empty => {}
            SelectionDeletes::Deleted(deleted) => {
                plan = Arc::new(Plan::Deleted {
                    data: plan,
                    deletes: Arc::new(SelectionDeleteSource::Deleted(deleted)),
                });
            }
            SelectionDeletes::Keep(keep) => {
                plan = Arc::new(Plan::Deleted {
                    data: plan,
                    deletes: Arc::new(SelectionDeleteSource::Keep(keep)),
                });
            }
        }
        Ok(plan)
    }

    /// Lowers a [`LayoutRef`] using an explicit [`VortexLowererRegistry`] (including
    /// custom user-defined [`crate::VortexLayoutLowerer`]s that inspect [`VortexLowerCx::scan_query`]).
    #[expect(clippy::too_many_arguments)]
    pub fn lower_layout_with_registry(
        &self,
        layout: &LayoutRef,
        segment_map: Arc<[SegmentSpec]>,
        registry: &VortexLowererRegistry,
        session: &VortexSession,
        segment_source: Arc<dyn SegmentSource>,
        object_id: ObjectId,
        row_range: Option<Range<u64>>,
        selection: SelectionDeletes,
        shared_state: Arc<VortexSharedState>,
    ) -> VortexResult<Arc<Plan>> {
        self.lower_layout_with_registry_and_query(
            layout,
            segment_map,
            registry,
            session,
            segment_source,
            object_id,
            row_range,
            selection,
            shared_state,
            None,
        )
    }

    /// Lowers an already-parsed [`Footer`] using an explicit [`VortexLowererRegistry`] (including
    /// custom user-defined [`crate::VortexLayoutLowerer`]s that inspect [`VortexLowerCx::scan_query`]).
    #[expect(clippy::too_many_arguments)]
    pub fn lower_footer_with_registry(
        &self,
        footer: &Footer,
        registry: &VortexLowererRegistry,
        session: &VortexSession,
        segment_source: Arc<dyn SegmentSource>,
        object_id: ObjectId,
        row_range: Option<Range<u64>>,
        selection: SelectionDeletes,
        shared_state: Arc<VortexSharedState>,
    ) -> VortexResult<Arc<Plan>> {
        self.lower_layout_with_registry(
            footer.layout(),
            Arc::clone(footer.segment_map()),
            registry,
            session,
            segment_source,
            object_id,
            row_range,
            selection,
            shared_state,
        )
    }

    /// Lowers an already-parsed [`Footer`] (or a `row_range` window of it) with an arbitrary
    /// [`SelectionDeletes`] summary (supporting both dense deleted masks and sparse kept indices).
    #[expect(clippy::too_many_arguments)]
    pub fn lower_footer_with_selection(
        &self,
        footer: &Footer,
        session: &VortexSession,
        segment_source: Arc<dyn SegmentSource>,
        object_id: ObjectId,
        row_range: Option<Range<u64>>,
        selection: SelectionDeletes,
        shared_state: Arc<VortexSharedState>,
    ) -> VortexResult<Arc<Plan>> {
        self.lower_footer_with_registry(
            footer,
            builtin_lowerer_registry(),
            session,
            segment_source,
            object_id,
            row_range,
            selection,
            shared_state,
        )
    }

    /// Lowers an already-parsed [`Footer`] (or a `row_range` window of it) into a [`Plan`] using
    /// this compiled query plan and the shared builtin lowerer registry.
    #[expect(clippy::too_many_arguments)]
    pub fn lower_footer(
        &self,
        footer: &Footer,
        session: &VortexSession,
        segment_source: Arc<dyn SegmentSource>,
        object_id: ObjectId,
        row_range: Option<Range<u64>>,
        deleted_rows: Option<RowSet>,
        shared_state: Arc<VortexSharedState>,
    ) -> VortexResult<Arc<Plan>> {
        let selection = deleted_rows.map_or(SelectionDeletes::KeepAll, SelectionDeletes::Deleted);
        self.lower_footer_with_selection(
            footer,
            session,
            segment_source,
            object_id,
            row_range,
            selection,
            shared_state,
        )
    }

    /// Lowers a single [`VortexFile`] (or a `row_range` window of it) with an arbitrary
    /// [`SelectionDeletes`] summary and optional physical [`ObjectIdentity`] for KV caching.
    #[expect(clippy::too_many_arguments)]
    pub fn lower_file_with_selection_and_identity(
        &self,
        file: &VortexFile,
        session: &VortexSession,
        segment_source: Arc<dyn SegmentSource>,
        object_id: ObjectId,
        object_identity: Option<ObjectIdentity>,
        row_range: Option<Range<u64>>,
        selection: SelectionDeletes,
        shared_state: Arc<VortexSharedState>,
    ) -> VortexResult<Arc<Plan>> {
        self.lower_layout_with_registry_query_and_identity(
            file.footer().layout(),
            Arc::clone(file.footer().segment_map()),
            builtin_lowerer_registry(),
            session,
            segment_source,
            object_id,
            object_identity,
            row_range,
            selection,
            shared_state,
            None,
        )
    }

    /// Lowers a single [`VortexFile`] (or a `row_range` window of it) with an arbitrary
    /// [`SelectionDeletes`] summary.
    #[expect(clippy::too_many_arguments)]
    pub fn lower_file_with_selection(
        &self,
        file: &VortexFile,
        session: &VortexSession,
        segment_source: Arc<dyn SegmentSource>,
        object_id: ObjectId,
        row_range: Option<Range<u64>>,
        selection: SelectionDeletes,
        shared_state: Arc<VortexSharedState>,
    ) -> VortexResult<Arc<Plan>> {
        self.lower_file_with_selection_and_identity(
            file,
            session,
            segment_source,
            object_id,
            None,
            row_range,
            selection,
            shared_state,
        )
    }

    /// Lowers a single [`VortexFile`] (or a `row_range` window of it) into a [`Plan`] using this
    /// compiled query plan and the shared builtin lowerer registry.
    #[expect(clippy::too_many_arguments)]
    pub fn lower_file(
        &self,
        file: &VortexFile,
        session: &VortexSession,
        segment_source: Arc<dyn SegmentSource>,
        object_id: ObjectId,
        row_range: Option<Range<u64>>,
        deleted_rows: Option<RowSet>,
        shared_state: Arc<VortexSharedState>,
    ) -> VortexResult<Arc<Plan>> {
        self.lower_footer(
            file.footer(),
            session,
            segment_source,
            object_id,
            row_range,
            deleted_rows,
            shared_state,
        )
    }

    /// Combines lazy table files into one [`Plan::Concat`] for cross-file work-stealing inside a
    /// single [`scandal::scan::Scan`].
    #[must_use]
    pub fn build_table_plan(files: Vec<Arc<VortexLazyTableFile>>, dtype: DType) -> Arc<Plan> {
        let mut total_rows = 0u64;
        let children: Vec<Arc<Plan>> = files
            .into_iter()
            .map(|file| {
                total_rows = total_rows.saturating_add(file.row_count());
                Arc::new(Plan::Lazy(file))
            })
            .collect();
        Arc::new(Plan::Concat {
            children,
            row_count: total_rows,
            dtype,
        })
    }

    /// Combines lazy table files into an [`OrderMode::Unordered`] table [`Plan`] that claims files
    /// in strict monotonic best-first order (`0, 1, 2, ...`) across concurrent workers regardless
    /// of `Frontier` bisection — ensuring Top-K dynamic filters converge on Wave 0 (`f_0 .. f_{W-1}`)
    /// and prune unopened later files at 0 bytes of I/O.
    ///
    /// Must only be used for [`scandal::scan::OrderMode::Unordered`] scans without a
    /// table-relative `row_limit` or `row_index()` projection.
    #[must_use]
    pub fn build_ordered_table_plan_with_priority(
        mut files: Vec<Arc<VortexLazyTableFile>>,
        dtype: DType,
        priority: Option<&PriorityOrder>,
    ) -> Arc<Plan> {
        if files.len() <= 1 {
            return Self::build_table_plan(files, dtype);
        }
        if let Some(po) = priority {
            let func = if po.descending {
                Max.bind(NumericalAggregateOpts::default())
            } else {
                Min.bind(NumericalAggregateOpts::default())
            };
            let req = AggRequest::expr(po.expr.clone(), func);
            let mut scored: Vec<(Option<Scalar>, Arc<VortexLazyTableFile>)> = files
                .into_iter()
                .map(|f| {
                    let stat = f.summarize_cached_stats(&req);
                    (stat, f)
                })
                .collect();
            if scored
                .iter()
                .any(|(st, _)| st.as_ref().is_some_and(|s| !s.is_null()))
            {
                let desc = po.descending;
                scored.sort_by(|a, b| compare_priority_scalars(a.0.as_ref(), b.0.as_ref(), desc));
            }
            files = scored.into_iter().map(|(_, f)| f).collect();
        }

        let slot_rows = files
            .iter()
            .map(|f| f.row_count())
            .max()
            .unwrap_or(1)
            .max(1);
        let n = files.len();
        let queue = Arc::new(OrderedFileQueue {
            files: Arc::from(files),
            next_idx: AtomicUsize::new(0),
        });
        let children: Vec<Arc<Plan>> = (0..n)
            .map(|slot_idx| {
                let node: Arc<dyn LazyNode> = Arc::new(OrderedTableFileSlot {
                    queue: Arc::clone(&queue),
                    slot_idx,
                    slot_rows,
                    dtype: dtype.clone(),
                });
                Arc::new(Plan::Lazy(node))
            })
            .collect();
        Arc::new(Plan::Concat {
            children,
            row_count: slot_rows.saturating_mul(n as u64),
            dtype,
        })
    }

    /// Collects [`IoIntent::Announce`] requests for all non-empty data segments of the columns
    /// decoded by this query plan directly from `footer`'s layout tree and `segment_map` in
    /// $O(\text{\#projected\_segments})$ without materializing per-morsel [`Plan`] children.
    pub fn collect_projected_segment_announces(
        &self,
        footer: &Footer,
        object_id: ObjectId,
    ) -> VortexResult<Vec<IoRequest>> {
        let root_layout = footer.layout();
        if root_layout.row_count() == 0 {
            return Ok(Vec::new());
        }
        let cols = self
            .blueprint
            .masks
            .decode_cols(self.blueprint.is_aggregate());
        let masks = cols.to_field_masks(root_layout.dtype());
        if masks.is_empty() {
            return Ok(Vec::new());
        }
        let segment_map = footer.segment_map().as_ref();
        let mut seen = FxHashSet::default();
        let mut out = Vec::new();
        collect_layout_segment_announces(
            root_layout,
            &masks,
            segment_map,
            object_id,
            false,
            &mut seen,
            &mut out,
        )?;
        Ok(out)
    }
}

fn collect_layout_segment_announces(
    layout: &LayoutRef,
    masks: &[FieldMask],
    segment_map: &[SegmentSpec],
    object_id: ObjectId,
    retain: bool,
    seen: &mut FxHashSet<u32>,
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    if masks.is_empty() || layout.row_count() == 0 {
        return Ok(());
    }
    let id = layout.encoding_id();
    if id == crate::layout_ids::flat() {
        for seg_id in layout.segment_ids() {
            let raw_id = *seg_id;
            if !seen.insert(raw_id) {
                continue;
            }
            let idx =
                usize::try_from(raw_id).map_err(|e| vortex_err!("SegmentId overflow: {e}"))?;
            let Some(spec) = segment_map.get(idx) else {
                vortex_bail!(
                    "SegmentId({idx}) out of bounds for segment_map (len={})",
                    segment_map.len()
                );
            };
            if spec.length == 0 {
                continue;
            }
            let target = ReadTarget::new(
                object_id,
                ByteRead::range_aligned(spec.offset, spec.length, spec.alignment),
            );
            out.push(
                IoRequest::new(IoRequestId(0), target, IoIntent::Announce)
                    .with_scope_retain(retain),
            );
        }
        return Ok(());
    }
    if id == crate::layout_ids::struct_() {
        if layout.dtype().is_nullable()
            && let Some(val_layout) = layout.slot(0)?
        {
            collect_layout_segment_announces(
                &val_layout,
                &[FieldMask::All],
                segment_map,
                object_id,
                retain,
                seen,
                out,
            )?;
        }
        let num_fields = layout.nslots().saturating_sub(1);
        let sf_opt = layout.dtype().as_struct_fields_opt();
        let indices = FieldMaskOps::resolve_struct_indices(layout.dtype(), masks);
        for idx in indices {
            if idx >= num_fields {
                continue;
            }
            let child_masks = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                None => vec![FieldMask::All],
            };
            if !child_masks.is_empty()
                && let Some(field_layout) = layout.slot(idx + 1)?
            {
                collect_layout_segment_announces(
                    &field_layout,
                    &child_masks,
                    segment_map,
                    object_id,
                    retain,
                    seen,
                    out,
                )?;
            }
        }
        return Ok(());
    }
    if id == crate::layout_ids::chunked() {
        for idx in 0..layout.nslots() {
            if let Some(child) = layout.slot(idx)? {
                collect_layout_segment_announces(
                    &child,
                    masks,
                    segment_map,
                    object_id,
                    retain,
                    seen,
                    out,
                )?;
            }
        }
        return Ok(());
    }
    if id == crate::layout_ids::zoned()
        || id == crate::layout_ids::zoned_v2()
        || id == crate::layout_ids::file_stats()
        || id == crate::layout_ids::stats()
        || id == crate::layout_ids::indexed()
    {
        if let Some(data) = layout.slot(0)? {
            collect_layout_segment_announces(
                &data,
                masks,
                segment_map,
                object_id,
                retain,
                seen,
                out,
            )?;
        }
        return Ok(());
    }
    if id == crate::layout_ids::variant() {
        // Avoid announcing unreferenced shredded fields or `core` storage; `VortexVariantNestedNode`
        // batches only the active shredded / core leaf reads in one coalesced `ReadBatch`.
        return Ok(());
    }
    if id == crate::layout_ids::dict() {
        if let Some(values) = layout.slot(0)? {
            collect_layout_segment_announces(
                &values,
                masks,
                segment_map,
                object_id,
                true,
                seen,
                out,
            )?;
        }
        if let Some(codes) = layout.slot(1)? {
            collect_layout_segment_announces(
                &codes,
                &[FieldMask::All],
                segment_map,
                object_id,
                retain,
                seen,
                out,
            )?;
        }
        return Ok(());
    }
    if id == crate::layout_ids::list() || id == crate::layout_ids::listview() {
        let is_listview = id == crate::layout_ids::listview();
        if let Some(offsets) = layout.slot(1)? {
            collect_layout_segment_announces(
                &offsets,
                &[FieldMask::All],
                segment_map,
                object_id,
                retain,
                seen,
                out,
            )?;
        }
        if is_listview && let Some(sizes) = layout.slot(2)? {
            collect_layout_segment_announces(
                &sizes,
                &[FieldMask::All],
                segment_map,
                object_id,
                retain,
                seen,
                out,
            )?;
        }
        let val_slot = if is_listview { 3 } else { 2 };
        if layout.dtype().is_nullable()
            && let Some(val_layout) = layout.slot(val_slot)?
        {
            collect_layout_segment_announces(
                &val_layout,
                &[FieldMask::All],
                segment_map,
                object_id,
                retain,
                seen,
                out,
            )?;
        }
        if let Some(elements) = layout.slot(0)? {
            let sub = FieldMaskOps::step(masks, &Field::ElementType);
            let elem_masks = if sub.is_empty() {
                vec![FieldMask::All]
            } else {
                sub
            };
            let retain_elems = retain || elements.encoding_id() == crate::layout_ids::flat();
            collect_layout_segment_announces(
                &elements,
                &elem_masks,
                segment_map,
                object_id,
                retain_elems,
                seen,
                out,
            )?;
        }
        return Ok(());
    }
    Ok(())
}

/// Optional callback invoked when [`VortexLazyTableFile`] reads a footer from storage so callers
/// (such as DuckDB's `MultiFileSession` or DataFusion's `FileMetadataCache`) can cache it.
pub type FooterCacheHook = Arc<dyn Fn(&Footer) + Send + Sync>;

/// Optional synchronous mid-scan file-pruning callback returning `Ok(true)` when a runtime dynamic
/// filter (e.g. Top-K or hash-join pushdown) proves this file can contribute zero rows.
pub type FilePruneHook = Arc<dyn Fn() -> VortexResult<bool> + Send + Sync>;

static DUMMY_SUMMARY_SCHEDULER: LazyLock<Arc<IoScheduler>> =
    LazyLock::new(|| Arc::new(IoScheduler::new(IoLimits::default(), None)));

fn compare_priority_scalars(
    a: Option<&Scalar>,
    b: Option<&Scalar>,
    descending: bool,
) -> CmpOrdering {
    let a = a.filter(|s| !s.is_null());
    let b = b.filter(|s| !s.is_null());
    match (a, b) {
        (Some(sa), Some(sb)) => {
            let ord = sa.partial_cmp(sb).unwrap_or(CmpOrdering::Equal);
            if descending { ord.reverse() } else { ord }
        }
        (Some(_), None) => CmpOrdering::Less,
        (None, Some(_)) => CmpOrdering::Greater,
        (None, None) => CmpOrdering::Equal,
    }
}

struct PrunablePlanSequence {
    inner: Arc<dyn PlanSequence>,
    pruner: FilePruneHook,
}

impl fmt::Debug for PrunablePlanSequence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PrunablePlanSequence")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl PlanSequence for PrunablePlanSequence {
    fn len(&self) -> usize {
        self.inner.len()
    }

    fn row_count(&self) -> u64 {
        self.inner.row_count()
    }

    fn dtype(&self) -> &DType {
        self.inner.dtype()
    }

    fn child_row_range(&self, idx: usize) -> Range<u64> {
        self.inner.child_row_range(idx)
    }

    fn materialize(&self, idx: usize, query: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        if (self.pruner)()? {
            return Ok(Arc::new(Plan::Concat {
                row_count: 0,
                dtype: self.inner.dtype().clone(),
                children: Vec::new(),
            }));
        }
        self.inner.materialize(idx, query)
    }

    fn child_index_at_row(&self, row: u64) -> Option<usize> {
        self.inner.child_index_at_row(row)
    }
}

fn wrap_plan_with_pruner(plan: Arc<Plan>, pruner: &FilePruneHook) -> Arc<Plan> {
    match plan.as_ref() {
        Plan::Sequence(seq) => Arc::new(Plan::Sequence(Arc::new(PrunablePlanSequence {
            inner: Arc::clone(seq),
            pruner: Arc::clone(pruner),
        }))),
        Plan::Indexed { data, evidence } => {
            let wrapped = wrap_plan_with_pruner(Arc::clone(data), pruner);
            if Arc::ptr_eq(&wrapped, data) {
                plan
            } else {
                Arc::new(Plan::Indexed {
                    data: wrapped,
                    evidence: Arc::clone(evidence),
                })
            }
        }
        Plan::Deleted { data, deletes } => {
            let wrapped = wrap_plan_with_pruner(Arc::clone(data), pruner);
            if Arc::ptr_eq(&wrapped, data) {
                plan
            } else {
                Arc::new(Plan::Deleted {
                    data: wrapped,
                    deletes: Arc::clone(deletes),
                })
            }
        }
        _ => plan,
    }
}

struct OrderedFileQueue {
    files: Arc<[Arc<VortexLazyTableFile>]>,
    next_idx: AtomicUsize,
}

struct OrderedTableFileSlot {
    queue: Arc<OrderedFileQueue>,
    slot_idx: usize,
    slot_rows: u64,
    dtype: DType,
}

impl fmt::Debug for OrderedTableFileSlot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OrderedTableFileSlot")
            .field("slot_idx", &self.slot_idx)
            .field("slot_rows", &self.slot_rows)
            .finish_non_exhaustive()
    }
}

impl LazyNode for OrderedTableFileSlot {
    fn row_count(&self) -> u64 {
        self.slot_rows
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn cache_identity(&self) -> Option<PlanCacheIdentity> {
        // `OrderedTableFileSlot` claims the next file dynamically via `queue.next_idx.fetch_add(1)`
        // inside `expand()`/`expand_query()`. Returning a peeked identity here would allow a KV hit
        // to bypass `fetch_add(1)` (duplicating files[0] and dropping files[last]) or race across
        // workers. Per-morsel `VortexFieldTable` identities still enable Tier-1/Tier-2 caching.
        None
    }

    fn expand(
        &self,
        masks: &[FieldMask],
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Arc<Plan>>> {
        let idx = self.queue.next_idx.fetch_add(1, Ordering::AcqRel);
        let Some(file) = self.queue.files.get(idx) else {
            let dtype = self.dtype.clone();
            return Box::pin(async move {
                Ok(Arc::new(Plan::Concat {
                    children: Vec::new(),
                    row_count: 0,
                    dtype,
                }))
            });
        };
        file.expand(masks, io)
    }

    fn expand_query<'a>(
        &'a self,
        query: &'a ScanQuery,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        let idx = self.queue.next_idx.fetch_add(1, Ordering::AcqRel);
        let Some(file) = self.queue.files.get(idx) else {
            let dtype = self.dtype.clone();
            return Box::pin(async move {
                Ok(Arc::new(Plan::Concat {
                    children: Vec::new(),
                    row_count: 0,
                    dtype,
                }))
            });
        };
        file.expand_query(query, io)
    }
}

/// A lazy file unit inside a multi-file Scan v3 table plan.
///
/// No I/O occurs until a worker claims this node; at that point it reads the footer completely
/// sans-IO through the scan's `IoScheduler` (or reuses a cached [`Footer`]), validates that its
/// schema matches the table `dtype`, and lowers the file into chunk/morsel plans that every worker
/// in the scan can steal.
pub struct VortexLazyTableFile {
    object_id: ObjectId,
    object_identity: Option<ObjectIdentity>,
    known_file_size: Option<u64>,
    known_row_count: Option<u64>,
    dtype: DType,
    session: VortexSession,
    query_plan: Arc<VortexQueryPlan>,
    cached_footer: Option<Footer>,
    on_footer: Option<FooterCacheHook>,
    pruner: Option<FilePruneHook>,
    row_range: Option<Range<u64>>,
    selection: Selection,
    shared_state: Option<Arc<VortexSharedState>>,
    decoded_cache: Option<Arc<DecodedSegmentCache>>,
    expected_workers: usize,
}

impl fmt::Debug for VortexLazyTableFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexLazyTableFile")
            .field("object_id", &self.object_id)
            .field("known_file_size", &self.known_file_size)
            .field("known_row_count", &self.known_row_count)
            .field("has_cached_footer", &self.cached_footer.is_some())
            .field("has_pruner", &self.pruner.is_some())
            .finish_non_exhaustive()
    }
}

impl VortexLazyTableFile {
    /// Creates a lazy file node registered on the scan's `IoScheduler` under `object_id`.
    #[must_use]
    pub fn new(
        object_id: ObjectId,
        dtype: DType,
        session: VortexSession,
        query_plan: Arc<VortexQueryPlan>,
    ) -> Self {
        Self {
            object_id,
            object_identity: None,
            known_file_size: None,
            known_row_count: None,
            dtype,
            session,
            query_plan,
            cached_footer: None,
            on_footer: None,
            pruner: None,
            row_range: None,
            selection: Selection::All,
            shared_state: None,
            decoded_cache: None,
            expected_workers: 1,
        }
    }

    /// Shares a single [`Arc<VortexSharedState>`] across multiple files in a table scan instead of
    /// allocating a dedicated `64 MiB` [`DecodedSegmentCache`] per file.
    #[must_use]
    pub fn with_shared_state(mut self, shared_state: Arc<VortexSharedState>) -> Self {
        self.shared_state = Some(shared_state);
        self
    }

    /// Attaches a physical storage [`ObjectIdentity`] for KV caching across lazy file opens.
    #[must_use]
    pub fn with_object_identity(mut self, identity: ObjectIdentity) -> Self {
        self.object_identity = Some(identity);
        self
    }

    /// Attaches an optional physical storage [`ObjectIdentity`] for KV caching.
    #[must_use]
    pub fn with_object_identity_opt(mut self, identity: Option<ObjectIdentity>) -> Self {
        self.object_identity = identity;
        self
    }

    /// Shares a single bounded [`Arc<DecodedSegmentCache>`] across multiple files in a table scan.
    #[must_use]
    pub fn with_decoded_cache(mut self, decoded_cache: Arc<DecodedSegmentCache>) -> Self {
        self.decoded_cache = Some(decoded_cache);
        self
    }

    /// Sets the expected worker count used for intra-chunk splitting.
    #[must_use]
    pub fn with_expected_workers(mut self, expected_workers: usize) -> Self {
        self.expected_workers = expected_workers.max(1);
        self
    }

    /// Attaches a known byte length so the footer suffix read becomes an exact range read.
    #[must_use]
    pub fn with_known_file_size(mut self, size: Option<u64>) -> Self {
        self.known_file_size = size;
        self
    }

    /// Attaches a known row count so `LazyNode::row_count` is exact before opening the footer.
    #[must_use]
    pub fn with_known_row_count(mut self, row_count: u64) -> Self {
        self.known_row_count = Some(row_count);
        self
    }

    /// Attaches a pre-parsed [`Footer`] so expanding this file performs zero footer I/O.
    #[must_use]
    pub fn with_cached_footer(mut self, footer: Footer) -> Self {
        self.known_row_count = Some(footer.row_count());
        self.cached_footer = Some(footer);
        self
    }

    /// Attaches a hook invoked after reading an uncached footer via `IoScheduler`.
    #[must_use]
    pub fn with_on_footer(mut self, hook: FooterCacheHook) -> Self {
        self.on_footer = Some(hook);
        self
    }

    /// Attaches a synchronous mid-scan file-pruning callback evaluated both before opening/lowering
    /// this file and before materializing each chunk of an already-opened file.
    #[must_use]
    pub fn with_pruner(
        mut self,
        pruner: impl Fn() -> VortexResult<bool> + Send + Sync + 'static,
    ) -> Self {
        self.pruner = Some(Arc::new(pruner));
        self
    }

    /// Restricts this file to a per-file row range and selection.
    #[must_use]
    pub fn with_row_filter(mut self, row_range: Option<Range<u64>>, selection: Selection) -> Self {
        self.row_range = row_range;
        self.selection = selection;
        self
    }

    /// Summarizes `req` from the cached [`Footer`]'s file-level statistics when this file covers
    /// the full row domain (`0..footer.row_count()` with `Selection::All`).
    #[must_use]
    pub fn summarize_cached_stats(&self, req: &AggRequest) -> Option<Scalar> {
        if self.row_range.is_some() || !matches!(self.selection, Selection::All) {
            return None;
        }
        let footer = self.cached_footer.as_ref()?;
        if footer.dtype() != &self.dtype {
            return None;
        }
        let source = VortexFileZoneSource::new(
            footer.row_count(),
            footer.statistics().cloned().map(Arc::new),
            self.dtype.clone(),
        );
        let sched = &*DUMMY_SUMMARY_SCHEDULER;
        let scope = sched.scope();
        let mut sess = sched.session(&scope);
        let mut io_cx = IoCx::new(sched, &mut sess, Some(&scope));
        let mask = ZoneMask { live: vec![true] };
        source
            .eval_aggregate(req, &mask, &mut io_cx)
            .now_or_never()?
            .ok()?
            .into_iter()
            .next()
            .flatten()
    }

    fn lower_opened_footer(
        &self,
        footer: &Footer,
        preloaded: FxHashMap<u32, BufferHandle>,
        runtime_query: Option<Arc<ScanQuery>>,
    ) -> VortexResult<Arc<Plan>> {
        if let Some(pruner) = &self.pruner
            && pruner()?
        {
            return Ok(Arc::new(Plan::Concat {
                children: Vec::new(),
                row_count: 0,
                dtype: self.dtype.clone(),
            }));
        }
        if footer.dtype() != &self.dtype {
            vortex_bail!(
                "Vortex table file dtype {} does not match table dtype {}",
                footer.dtype(),
                self.dtype
            );
        }
        let file_rows = footer.row_count();
        let active_range = self.row_range.as_ref().map_or(0..file_rows, |r| {
            r.start.min(file_rows)..r.end.min(file_rows)
        });
        let selection = selection_to_deletes(&self.selection, &active_range);
        if matches!(selection, SelectionDeletes::Empty)
            || runtime_query.as_deref().is_some_and(ScanQuery::is_empty)
        {
            return Ok(Arc::new(Plan::Concat {
                children: Vec::new(),
                row_count: 0,
                dtype: self.dtype.clone(),
            }));
        }

        let is_full_file =
            active_range.start == 0 && active_range.end == file_rows && selection.is_keep_all();
        let conjuncts = &self.query_plan.blueprint().conjuncts;
        let mut keep_file_indexed: Option<Arc<VortexFileZoneSource>> = None;

        // Evaluate file-level `Footer::statistics()` synchronously right here (`0` layout lowering
        // when falsified, and `0` `Plan::Indexed` / `Frontier::push_scout` hop when the file
        // survives without satisfying any conjunct or aggregate!).
        if is_full_file
            && file_rows > 0
            && let Some(file_stats) = footer.statistics()
            && (!conjuncts.is_empty()
                || self.query_plan.blueprint().is_aggregate()
                || matches!(self.query_plan.blueprint().emit, Emit::GroupBy { .. }))
        {
            let file_source = Arc::new(VortexFileZoneSource::new(
                file_rows,
                Some(Arc::new(file_stats.clone())),
                self.dtype.clone(),
            ));
            let file_bounds = file_source.zone_bounds();
            let sched = &*DUMMY_SUMMARY_SCHEDULER;
            let scope = sched.scope();
            let mut sess = sched.session(&scope);
            let mut io_cx = IoCx::new(sched, &mut sess, Some(&scope));
            let mut exec_ctx = self.session.create_execution_ctx();
            let mut any_satisfied = false;

            for c in conjuncts {
                let falsify_opt = if DynamicExprUpdates::new(&c.eval).is_some() {
                    let snapped = Blueprint::snapshot_dynamic_expr(&c.eval);
                    if let Some(sc) = snapped.as_opt::<Literal>()
                        && let Some(b) = sc.as_bool_opt()
                    {
                        match b.value() {
                            Some(true) => None,
                            Some(false) | None => {
                                return Ok(Arc::new(Plan::Concat {
                                    children: Vec::new(),
                                    row_count: 0,
                                    dtype: self.dtype.clone(),
                                }));
                            }
                        }
                    } else {
                        EvidenceEvaluator::compile_falsify_with_session(&snapped, &self.session)
                    }
                } else {
                    c.falsify_proof.clone()
                };
                if let Some(proof) = &falsify_opt
                    && let Some(Ok(mask)) = EvidenceEvaluator::eval_proof_now(
                        proof,
                        file_source.as_ref(),
                        &file_bounds,
                        &mut io_cx,
                        &mut exec_ctx,
                    )
                    && !mask.is_empty()
                    && mask.value(0)
                {
                    return Ok(Arc::new(Plan::Concat {
                        children: Vec::new(),
                        row_count: 0,
                        dtype: self.dtype.clone(),
                    }));
                }
                if !any_satisfied
                    && let Some(sat_proof) = &c.satisfy_proof
                    && let Some(Ok(mask)) = EvidenceEvaluator::eval_proof_now(
                        sat_proof,
                        file_source.as_ref(),
                        &file_bounds,
                        &mut io_cx,
                        &mut exec_ctx,
                    )
                    && !mask.is_empty()
                    && mask.value(0)
                {
                    any_satisfied = true;
                }
            }

            if any_satisfied
                || self.query_plan.blueprint().is_aggregate()
                || matches!(self.query_plan.blueprint().emit, Emit::GroupBy { .. })
            {
                keep_file_indexed = Some(file_source);
            }
        }

        let shared_state = if let Some(shared) = &self.shared_state {
            shared.insert_preloaded_for_object(self.object_id, preloaded);
            Arc::clone(shared)
        } else {
            let mut st = VortexSharedState::with_preloaded_segments(preloaded)
                .with_defer_canonical(true)
                .with_expected_workers(self.expected_workers);
            if let Some(cache) = &self.decoded_cache {
                st = st.with_decoded_segment_cache(Arc::clone(cache));
            }
            Arc::new(st)
        };
        let segments: Arc<dyn SegmentSource> = Arc::new(UnreachableSegmentSource);
        let mut plan = self
            .query_plan
            .lower_layout_with_registry_query_and_identity(
                footer.layout(),
                Arc::clone(footer.segment_map()),
                builtin_lowerer_registry(),
                &self.session,
                segments,
                self.object_id,
                self.object_identity.clone(),
                Some(active_range),
                selection,
                shared_state,
                runtime_query,
            )?;
        if let Some(pruner) = &self.pruner {
            plan = wrap_plan_with_pruner(plan, pruner);
        }
        if let Some(evidence) = keep_file_indexed {
            return Ok(Arc::new(Plan::Indexed {
                data: plan,
                evidence,
            }));
        }
        Ok(plan)
    }
}

impl LazyNode for VortexLazyTableFile {
    fn row_count(&self) -> u64 {
        let Some(file_rows) = self.known_row_count else {
            return 0;
        };
        let active = self.row_range.as_ref().map_or(0..file_rows, |r| {
            r.start.min(file_rows)..r.end.min(file_rows)
        });
        active.end.saturating_sub(active.start)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn summarize(&self, req: &AggRequest) -> Option<Scalar> {
        if self.pruner.is_some() {
            return None;
        }
        self.summarize_cached_stats(req)
    }

    fn cache_identity(&self) -> Option<PlanCacheIdentity> {
        if self.pruner.is_some() {
            return None;
        }
        let object = self.object_identity.clone()?;
        let file_rows = self
            .cached_footer
            .as_ref()
            .map(Footer::row_count)
            .or(self.known_row_count)?;
        let active = self.row_range.as_ref().map_or(0..file_rows, |r| {
            r.start.min(file_rows)..r.end.min(file_rows)
        });
        let mut id = PlanCacheIdentity::new("vortex", object, active.clone());
        match selection_to_deletes(&self.selection, &active) {
            SelectionDeletes::KeepAll => {}
            SelectionDeletes::Empty => return None,
            SelectionDeletes::Deleted(deleted) => {
                id = id.with_delete_digest(CanonicalFingerprint::delete_rowset_digest(
                    &deleted, false,
                ));
            }
            SelectionDeletes::Keep(keep) => {
                id = id.with_delete_digest(CanonicalFingerprint::delete_rowset_digest(&keep, true));
            }
        }
        Some(id)
    }

    fn expand(
        &self,
        _masks: &[FieldMask],
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Arc<Plan>>> {
        self.expand_with_runtime_query(None, io)
    }

    fn expand_query<'a>(
        &'a self,
        query: &'a ScanQuery,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        if query.is_empty() {
            let dtype = self.dtype.clone();
            return Box::pin(async move {
                Ok(Arc::new(Plan::Concat {
                    children: Vec::new(),
                    row_count: 0,
                    dtype,
                }))
            });
        }
        self.expand_with_runtime_query(Some(Arc::new(query.clone())), io)
    }
}

impl VortexLazyTableFile {
    fn expand_with_runtime_query(
        &self,
        runtime_query: Option<Arc<ScanQuery>>,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Arc<Plan>>> {
        if let Some(pruner) = &self.pruner {
            match pruner() {
                Ok(true) => {
                    let dtype = self.dtype.clone();
                    return Box::pin(async move {
                        Ok(Arc::new(Plan::Concat {
                            children: Vec::new(),
                            row_count: 0,
                            dtype,
                        }))
                    });
                }
                Ok(false) => {}
                Err(err) => return Box::pin(async move { Err(err) }),
            }
        }
        if let Some(footer) = self.cached_footer.clone() {
            return Box::pin(async move {
                self.lower_opened_footer(&footer, FxHashMap::default(), runtime_query)
            });
        }
        let object_id = self.object_id;
        let known_file_size = self.known_file_size;
        let session = self.session.clone();
        let scheduler = Arc::clone(io.scheduler());
        Box::pin(async move {
            let scope = scheduler.scope();
            let mut owned_sess = scheduler.session(&scope);
            let mut sub_io = IoCx::new(&scheduler, &mut owned_sess, Some(&scope));
            let (footer, preloaded) =
                open_footer_sans_io(object_id, known_file_size, None, &session, &mut sub_io)
                    .await?;
            if let Some(hook) = &self.on_footer {
                hook(&footer);
            }
            self.lower_opened_footer(&footer, preloaded, runtime_query)
        })
    }
}

/// Default maximum number of compiled [`VortexQueryPlan`] entries retained in a
/// [`VortexQueryPlanCache`] (`256`, bounded FIFO eviction).
pub const DEFAULT_QUERY_PLAN_CACHE_CAPACITY: usize = 256;

type QueryPlanCacheKey = (ExactBoundExpr, Option<ExactBoundExpr>, DType, bool);

#[derive(Debug, Default)]
struct QueryPlanCacheInner {
    entries: FxHashMap<QueryPlanCacheKey, Arc<VortexQueryPlan>>,
    fifo: VecDeque<QueryPlanCacheKey>,
}

/// Thread-safe bounded cache of [`VortexQueryPlan`]s keyed by `(projection, filter, file_dtype)`.
///
/// In homogeneous multi-file scans every file shares the exact same entry (1 hit after the first
/// file); under schema evolution or ad-hoc parameter churn, entries are capped at `capacity`
/// ([`DEFAULT_QUERY_PLAN_CACHE_CAPACITY`] by default) via FIFO eviction so long-lived sessions
/// never grow unbounded.
#[derive(Debug)]
pub struct VortexQueryPlanCache {
    inner: RwLock<QueryPlanCacheInner>,
    capacity: usize,
}

impl Default for VortexQueryPlanCache {
    fn default() -> Self {
        Self::new()
    }
}

impl VortexQueryPlanCache {
    /// Creates an empty [`VortexQueryPlanCache`] bounded to [`DEFAULT_QUERY_PLAN_CACHE_CAPACITY`].
    #[must_use]
    pub fn new() -> Self {
        Self::with_capacity(DEFAULT_QUERY_PLAN_CACHE_CAPACITY)
    }

    /// Creates an empty [`VortexQueryPlanCache`] with an explicit FIFO `capacity`.
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            inner: RwLock::new(QueryPlanCacheInner::default()),
            capacity,
        }
    }

    /// Returns the configured maximum number of cached query plans.
    #[inline]
    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.capacity
    }

    /// Returns the number of currently cached query plans.
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.read().entries.len()
    }

    /// Returns `true` when zero query plans are cached.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.inner.read().entries.is_empty()
    }

    /// Looks up or compiles a projection [`VortexQueryPlan`] for `(filter, projection, root_dtype)`.
    #[must_use]
    pub fn get_or_compile_project(
        &self,
        filter: Option<BoundExpression>,
        projection: BoundExpression,
        root_dtype: &DType,
    ) -> Arc<VortexQueryPlan> {
        self.get_or_compile_project_inner(filter, projection, root_dtype, None, false)
    }

    /// Looks up or compiles a projection [`VortexQueryPlan`] using `session` for extension
    /// `StatsRewriteRule` lookup (`falsify` / `satisfy`).
    #[must_use]
    pub fn get_or_compile_project_with_session(
        &self,
        filter: Option<BoundExpression>,
        projection: BoundExpression,
        root_dtype: &DType,
        session: &VortexSession,
    ) -> Arc<VortexQueryPlan> {
        self.get_or_compile_project_inner(filter, projection, root_dtype, Some(session), false)
    }

    /// Looks up or compiles a projection [`VortexQueryPlan`] whose dynamic filter conjuncts are
    /// advisory (re-enforced by an upstream operator such as DataFusion `SortExec`/`HashJoinExec`),
    /// enabling [`Blueprint::with_skip_unselective_dynamic`].
    #[must_use]
    pub fn get_or_compile_advisory_project_with_session(
        &self,
        filter: Option<BoundExpression>,
        projection: BoundExpression,
        root_dtype: &DType,
        session: &VortexSession,
    ) -> Arc<VortexQueryPlan> {
        self.get_or_compile_project_inner(filter, projection, root_dtype, Some(session), true)
    }

    fn get_or_compile_project_inner(
        &self,
        filter: Option<BoundExpression>,
        projection: BoundExpression,
        root_dtype: &DType,
        session: Option<&VortexSession>,
        skip_unselective_dynamic: bool,
    ) -> Arc<VortexQueryPlan> {
        let key = (
            ExactBoundExpr(projection.clone()),
            filter.clone().map(ExactBoundExpr),
            root_dtype.clone(),
            skip_unselective_dynamic,
        );
        if self.capacity > 0
            && let Some(cached) = self.inner.read().entries.get(&key)
        {
            return Arc::clone(cached);
        }
        let mut guard = self.inner.write();
        if self.capacity > 0
            && let Some(cached) = guard.entries.get(&key)
        {
            return Arc::clone(cached);
        }
        let mut plan = match session {
            Some(s) => {
                VortexQueryPlan::compile_project_with_session(filter, projection, root_dtype, s)
            }
            None => VortexQueryPlan::compile_project(filter, projection, root_dtype),
        };
        if skip_unselective_dynamic {
            plan.blueprint = Arc::new(
                plan.blueprint
                    .as_ref()
                    .clone()
                    .with_skip_unselective_dynamic(true),
            );
        }
        let compiled = Arc::new(plan);
        if self.capacity == 0 {
            return compiled;
        }
        while guard.entries.len() >= self.capacity {
            let Some(oldest) = guard.fifo.pop_front() else {
                break;
            };
            guard.entries.remove(&oldest);
        }
        guard.fifo.push_back(key.clone());
        guard.entries.insert(key, Arc::clone(&compiled));
        compiled
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use scandal::compile::Blueprint;
    use scandal::io::{
        CoalesceConfig, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec,
    };
    use scandal::kernel::RowSet;
    use scandal::plan::{ColMask, DeleteSource, FieldId, LazyNode, Plan};
    use scandal::scan::{OrderMode, Progress, Scan};
    use vortex_array::IntoArray;
    use vortex_array::aggregate_fn::session::AggregateFnSession;
    use vortex_array::arrays::{PrimitiveArray, StructArray};
    use vortex_array::dtype::session::DTypeSession;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::memory::MemorySession;
    use vortex_array::optimizer::kernels::KernelSession;
    use vortex_array::scalar_fn::session::ScalarFnSession;
    use vortex_array::session::ArraySession;
    use vortex_buffer::{Buffer, ByteBufferMut};
    use vortex_error::VortexResult;
    use vortex_expr::stats::StatsSession;
    use vortex_expr::{col, eq, lit, root};
    use vortex_file::{OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder};
    use vortex_io::runtime::single::block_on as vx_block_on;
    use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
    use vortex_layout::session::LayoutSession;
    use vortex_scan::selection::Selection;
    use vortex_scan::strict_sorted_buffer::StrictSortedBuffer;
    use vortex_session::VortexSession;

    use super::{
        SelectionDeleteSource, VortexLazyTableFile, VortexQueryPlan, VortexQueryPlanCache,
    };
    use crate::{ObjectStoreIoPump, VortexPlanBuilder, VortexSharedState};

    fn test_session() -> VortexSession {
        let session = VortexSession::empty()
            .with::<DTypeSession>()
            .with::<ArraySession>()
            .with::<KernelSession>()
            .with::<LayoutSession>()
            .with::<ScalarFnSession>()
            .with::<StatsSession>()
            .with::<AggregateFnSession>()
            .with::<MemorySession>()
            .with::<RuntimeSession>();
        vortex_expr::initialize(&session);
        vortex_functions::initialize(&session);
        vortex_layout::initialize(&session);
        vortex_scan::initialize(&session);
        vortex_file::register_default_encodings(&session);
        session
    }

    #[test]
    fn projected_segment_announces_coalesce_column_major_multi_morsel_scan() -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = test_session().with_handle(handle);
            let n: i64 = 262_144;
            let col_a = PrimitiveArray::from_iter(0..n).into_array();
            let col_b = PrimitiveArray::from_iter((0..n).map(|x| x * 7)).into_array();
            let root =
                StructArray::from_fields(&[("col_a", col_a), ("col_b", col_b)])?.into_array();

            let mut out = ByteBufferMut::empty();
            let strategy = WriteStrategyBuilder::from_session(&session)
                .with_row_block_size(131_072)
                .with_data_block_target_bytes(None)
                .build();
            session
                .write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut out, root.to_array_stream())
                .await?;
            let file_bytes = out.freeze();

            let vxf = session.open_options().open_buffer(file_bytes.clone())?;
            let root_dt = vxf.dtype().clone();

            let bp_a = Arc::new(Blueprint::compile(
                &root_dt,
                None,
                ColMask::from_indices(vec![FieldId(0)]),
            )?);
            let qp_a = VortexQueryPlan::from_blueprint(bp_a, &root_dt);

            let bp_b = Arc::new(Blueprint::compile(
                &root_dt,
                None,
                ColMask::from_indices(vec![FieldId(1)]),
            )?);
            let qp_b = VortexQueryPlan::from_blueprint(bp_b, &root_dt);

            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let obj_id = scheduler.register(ObjectSpec::new(
                ObjectIdentity::unique("vx-col-major-announce"),
                16,
                Some(CoalesceConfig::object_storage()),
                Some(file_bytes.len() as u64),
            ));

            let announces_a = qp_a.collect_projected_segment_announces(vxf.footer(), obj_id)?;
            let announces_b = qp_b.collect_projected_segment_announces(vxf.footer(), obj_id)?;
            assert!(
                announces_a.len() >= 2,
                "expected >= 2 chunks for col_a, got {}",
                announces_a.len()
            );
            for req_a in &announces_a {
                assert!(
                    announces_b.iter().all(|req_b| req_b.target != req_a.target),
                    "col_a announce leaked col_b segment {:?}",
                    req_a.target
                );
            }

            let shared_state = Arc::new(VortexSharedState::new());
            let plan = qp_a.lower_file(
                &vxf,
                &session,
                vxf.segment_source(),
                obj_id,
                None,
                None,
                shared_state,
            )?;

            let scan = Scan::open_with_scheduler(
                plan,
                Arc::clone(qp_a.blueprint()),
                Arc::clone(&scheduler),
                OrderMode::Unordered,
            )
            .with_session(session.clone())
            .with_expected_workers(4);
            scan.announce_reads(announces_a);

            let mut workers: Vec<_> = (0..4).map(|_| scan.worker()).collect();
            let mut done = [false; 4];
            let mut total_rows = 0usize;
            let mut total_physical_reads = 0usize;

            while !done.iter().all(|&d| d) {
                let mut progressed = false;
                for (idx, w) in workers.iter_mut().enumerate() {
                    if done[idx] {
                        continue;
                    }
                    match w.step()? {
                        Progress::Batch(b) => {
                            total_rows += b.len();
                            progressed = true;
                        }
                        Progress::Yield => {
                            progressed = true;
                        }
                        Progress::Blocked(_) => {}
                        Progress::Done => {
                            done[idx] = true;
                            progressed = true;
                        }
                    }
                }
                let pumped = ObjectStoreIoPump::pump_in_memory(&scheduler, &file_bytes);
                total_physical_reads += pumped;
                if !progressed && pumped == 0 {
                    vortex_error::vortex_bail!("stalled waiting on workers");
                }
            }

            assert_eq!(total_rows, 262_144);
            assert_eq!(
                total_physical_reads, 1,
                "expected column-major announce + shared_scopes to coalesce all col_a chunks across 4 sub-split workers into 1 physical read, got {total_physical_reads}"
            );
            Ok(())
        })
    }

    #[test]
    fn ordered_table_plan_claims_wave_zero_monotonically_and_prunes_mid_scan_at_zero_io()
    -> VortexResult<()> {
        use scandal::io::{ByteRead, ReadResult};
        use std::sync::atomic::{AtomicI64, Ordering as AtomicOrdering};
        use vortex_array::buffer::BufferHandle;

        vx_block_on(|handle| async {
            let session = test_session().with_handle(handle);
            let num_files = 16usize;
            let rows_per_file = 32_768_i64;
            let mut file_blobs = Vec::with_capacity(num_files);
            let mut footers = Vec::with_capacity(num_files);

            for file_idx in 0..num_files {
                let base = (file_idx as i64) * 1_000_000;
                let ts = PrimitiveArray::from_iter(base..(base + rows_per_file)).into_array();
                let root = StructArray::from_fields(&[("event_time", ts)])?.into_array();
                let mut out = ByteBufferMut::empty();
                let strategy = WriteStrategyBuilder::from_session(&session)
                    .with_row_block_size(8_192)
                    .with_data_block_target_bytes(None)
                    .build();
                session
                    .write_options()
                    .disable_editions()
                    .with_strategy(strategy)
                    .write(&mut out, root.to_array_stream())
                    .await?;
                let bytes = out.freeze();
                let vxf = session.open_options().open_buffer(bytes.clone())?;
                footers.push(vxf.footer().clone());
                file_blobs.push(bytes);
            }

            let root_dt = footers[0].dtype().clone();
            let bp = Arc::new(Blueprint::compile(
                &root_dt,
                None,
                ColMask::from_indices(vec![FieldId(0)]),
            )?);
            let qp = Arc::new(VortexQueryPlan::from_blueprint(Arc::clone(&bp), &root_dt));

            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let cutoff_ts = Arc::new(AtomicI64::new(i64::MAX));
            let mut obj_to_idx = rustc_hash::FxHashMap::default();
            let mut lazy_files = Vec::with_capacity(num_files);

            for (file_idx, (bytes, footer)) in file_blobs.iter().zip(footers).enumerate() {
                let obj_id = scheduler.register(ObjectSpec::new(
                    ObjectIdentity::unique(&format!("f-{file_idx}")),
                    16,
                    None,
                    Some(bytes.len() as u64),
                ));
                obj_to_idx.insert(obj_id, file_idx);
                let file_min_ts = (file_idx as i64) * 1_000_000;
                let cutoff_ref = Arc::clone(&cutoff_ts);
                let lazy = super::VortexLazyTableFile::new(
                    obj_id,
                    root_dt.clone(),
                    session.clone(),
                    Arc::clone(&qp),
                )
                .with_known_file_size(Some(bytes.len() as u64))
                .with_cached_footer(footer)
                .with_pruner(move || Ok(file_min_ts > cutoff_ref.load(AtomicOrdering::Acquire)));
                lazy_files.push(Arc::new(lazy));
            }

            let plan =
                VortexQueryPlan::build_ordered_table_plan_with_priority(lazy_files, root_dt, None);
            let scan =
                Scan::open_with_scheduler(plan, bp, Arc::clone(&scheduler), OrderMode::Unordered)
                    .with_session(session.clone())
                    .with_expected_workers(4);

            let mut workers: Vec<_> = (0..4).map(|_| scan.worker()).collect();
            let mut done = [false; 4];
            let mut reads_per_file = vec![0usize; num_files];
            let mut pr_buf = Vec::new();
            let mut batches = 0usize;

            while !done.iter().all(|&d| d) {
                let mut progressed = false;
                for (idx, w) in workers.iter_mut().enumerate() {
                    if done[idx] {
                        continue;
                    }
                    match w.step()? {
                        Progress::Batch(_) => {
                            batches += 1;
                            progressed = true;
                            // Simulate Top-K tightening to file 0's range as soon as the first batch arrives!
                            if batches == 1 {
                                cutoff_ts.store(500_000, AtomicOrdering::Release);
                            }
                        }
                        Progress::Yield => {
                            progressed = true;
                        }
                        Progress::Blocked(_) => {}
                        Progress::Done => {
                            done[idx] = true;
                            progressed = true;
                        }
                    }
                }
                pr_buf.clear();
                let n = scheduler.take_reads(32, &mut pr_buf);
                for pr in pr_buf.drain(..) {
                    let f_idx = obj_to_idx[&pr.object];
                    reads_per_file[f_idx] += 1;
                    let src = &file_blobs[f_idx];
                    let slice = match pr.read {
                        ByteRead::Range { offset, len, .. } => {
                            let s = offset as usize;
                            src.slice(s..(s + len as usize))
                        }
                        ByteRead::Suffix { len } => {
                            let l = (len as usize).min(src.len());
                            src.slice((src.len() - l)..src.len())
                        }
                    };
                    scheduler.complete(
                        pr.id,
                        Ok(ReadResult::new(
                            BufferHandle::new_host(slice),
                            Some(src.len() as u64),
                        )),
                    );
                }
                if !progressed && n == 0 {
                    vortex_error::vortex_bail!("stalled waiting on workers");
                }
            }

            assert!(batches >= 1);
            // Wave 0 claimed only files 0..4 (never bisection files 8 or 12!), so files 4..16 must do ZERO I/O!
            for (f_idx, &reads) in reads_per_file.iter().enumerate().take(num_files).skip(4) {
                assert_eq!(
                    reads, 0,
                    "unopened file {f_idx} should be pruned at 0 I/O, got {reads} reads"
                );
            }
            // And already-opened Wave-0 files 1..4 prune remaining chunks mid-scan instead of reading all 4 chunks!
            let wave0_other_reads: usize = reads_per_file[1..4].iter().sum();
            assert!(
                wave0_other_reads < 3 * 4,
                "expected mid-scan PrunablePlanSequence to prune remaining chunks of files 1..4, got reads {:?}",
                &reads_per_file[0..4]
            );
            Ok(())
        })
    }

    #[test]
    fn query_plan_cache_enforces_bounded_fifo_eviction() -> VortexResult<()> {
        let dt = DType::struct_(
            [("k", DType::Primitive(PType::I64, Nullability::NonNullable))],
            Nullability::NonNullable,
        );
        let proj = root().bind(&dt)?;
        let cache = VortexQueryPlanCache::with_capacity(2);
        assert_eq!(cache.capacity(), 2);

        let f0 = eq(col("k"), lit(0_i64)).bind(&dt)?;
        let f1 = eq(col("k"), lit(1_i64)).bind(&dt)?;
        let f2 = eq(col("k"), lit(2_i64)).bind(&dt)?;

        let p0_first = cache.get_or_compile_project(Some(f0.clone()), proj.clone(), &dt);
        let p0_hit = cache.get_or_compile_project(Some(f0.clone()), proj.clone(), &dt);
        assert!(Arc::ptr_eq(&p0_first, &p0_hit));
        assert_eq!(cache.len(), 1);

        let p1 = cache.get_or_compile_project(Some(f1.clone()), proj.clone(), &dt);
        assert_eq!(cache.len(), 2);

        // Inserting `f2` must evict `f0` (FIFO) while retaining `f1`.
        let _p2 = cache.get_or_compile_project(Some(f2), proj.clone(), &dt);
        assert_eq!(cache.len(), 2);

        let p1_hit = cache.get_or_compile_project(Some(f1), proj.clone(), &dt);
        assert!(Arc::ptr_eq(&p1, &p1_hit));

        let p0_recompiled = cache.get_or_compile_project(Some(f0), proj, &dt);
        assert!(
            !Arc::ptr_eq(&p0_first, &p0_recompiled),
            "oldest FIFO entry f0 should have been evicted when capacity=2 was exceeded"
        );
        assert_eq!(cache.len(), 2);
        Ok(())
    }

    #[test]
    fn vortex_cache_identity_and_selection_delete_digest_invariants() -> VortexResult<()> {
        vx_block_on(|handle| async {
            let session = test_session().with_handle(handle);
            let total_rows = 24_576_i64;
            let k = PrimitiveArray::from_iter(0..total_rows).into_array();
            let v = PrimitiveArray::from_iter((0..total_rows).map(|x| x * 2)).into_array();
            let root_arr = StructArray::from_fields(&[("k", k), ("v", v)])?.into_array();
            let mut out = ByteBufferMut::empty();
            let strategy = WriteStrategyBuilder::from_session(&session)
                .with_row_block_size(8_192)
                .with_data_block_target_bytes(None)
                .build();
            session
                .write_options()
                .disable_editions()
                .with_strategy(strategy)
                .write(&mut out, root_arr.to_array_stream())
                .await?;
            let bytes = out.freeze();

            let open_one = |ident: Option<ObjectIdentity>| -> VortexResult<Arc<Plan>> {
                let vxf = session.open_options().open_buffer(bytes.clone())?;
                let mut builder = VortexPlanBuilder::new(session.clone(), ObjectId(1))
                    .with_target_morsel_rows(Some(8_192));
                if let Some(id) = ident {
                    builder = builder.with_object_identity(id);
                }
                builder.build_footer(vxf.footer())
            };

            // 1. Omitted identity -> fail-closed (`None`).
            let unident_plan = open_one(None)?;
            let Plan::Sequence(unident_seq) = unident_plan.as_ref() else {
                vortex_error::vortex_bail!("expected Plan::Sequence, got {unident_plan:?}");
            };
            assert!(unident_seq.materialize(0, None)?.cache_identity().is_none());

            // 2. Two independent opens of the same versioned file produce identical fingerprints,
            //    distinct windows produce distinct fingerprints, and distinct versions produce
            //    distinct fingerprints.
            let id_v1_a = ObjectIdentity::versioned("s3://bucket/data.vortex", "etag-v1");
            let id_v1_b = ObjectIdentity::versioned("s3://bucket/data.vortex", "etag-v1");
            let id_v2 = ObjectIdentity::versioned("s3://bucket/data.vortex", "etag-v2");

            let plan_a = open_one(Some(id_v1_a.clone()))?;
            let plan_b = open_one(Some(id_v1_b))?;
            let plan_v2 = open_one(Some(id_v2))?;

            let (Plan::Sequence(seq_a), Plan::Sequence(seq_b), Plan::Sequence(seq_v2)) =
                (plan_a.as_ref(), plan_b.as_ref(), plan_v2.as_ref())
            else {
                vortex_error::vortex_bail!("expected multi-window Plan::Sequence");
            };
            assert!(seq_a.len() >= 3);

            let win0_a = seq_a
                .materialize(0, None)?
                .cache_identity()
                .ok_or_else(|| vortex_error::vortex_err!("missing win0 cache_identity"))?;
            let win1_a = seq_a
                .materialize(1, None)?
                .cache_identity()
                .ok_or_else(|| vortex_error::vortex_err!("missing win1 cache_identity"))?;
            let win0_b = seq_b
                .materialize(0, None)?
                .cache_identity()
                .ok_or_else(|| vortex_error::vortex_err!("missing win0_b cache_identity"))?;
            let win0_v2 = seq_v2
                .materialize(0, None)?
                .cache_identity()
                .ok_or_else(|| vortex_error::vortex_err!("missing win0_v2 cache_identity"))?;

            assert_eq!(win0_a.format_tag, "vortex");
            assert!(win0_a.has_version_token());
            assert_eq!(win0_a.row_range, 0..8_192);
            assert_eq!(win1_a.row_range, 8_192..16_384);
            assert_eq!(win0_a.fingerprint_bytes(), win0_b.fingerprint_bytes());
            assert_ne!(win0_a.fingerprint_bytes(), win1_a.fingerprint_bytes());
            assert_ne!(win0_a.fingerprint_bytes(), win0_v2.fingerprint_bytes());

            // 3. `SelectionDeleteSource::cache_digest()` changes when deleted/kept rows change,
            //    and `VortexLazyTableFile` / `OrderedTableFileSlot` expose `cache_identity()`.
            let del_1 = SelectionDeleteSource::Deleted(RowSet::from_indices(vec![1, 5]));
            let del_2 = SelectionDeleteSource::Deleted(RowSet::from_indices(vec![1, 6]));
            let keep_1 = SelectionDeleteSource::Keep(RowSet::from_indices(vec![1, 5]));
            assert_ne!(del_1.cache_digest(), del_2.cache_digest());
            assert_ne!(del_1.cache_digest(), keep_1.cache_digest());
            assert!(del_1.cache_digest().is_some());

            let vxf = session.open_options().open_buffer(bytes.clone())?;
            let root_dt = vxf.dtype().clone();
            let qp = Arc::new(VortexQueryPlan::compile_project(
                None,
                root().bind(&root_dt)?,
                &root_dt,
            ));
            let lazy_a = Arc::new(
                VortexLazyTableFile::new(
                    ObjectId(1),
                    root_dt.clone(),
                    session.clone(),
                    Arc::clone(&qp),
                )
                .with_object_identity(id_v1_a)
                .with_cached_footer(vxf.footer().clone())
                .with_row_filter(
                    None,
                    Selection::IncludeByIndex(StrictSortedBuffer::try_new(Buffer::from_iter([
                        2_u64, 10,
                    ]))?),
                ),
            );
            let lazy_b = Arc::new(
                VortexLazyTableFile::new(
                    ObjectId(2),
                    root_dt.clone(),
                    session.clone(),
                    Arc::clone(&qp),
                )
                .with_object_identity(ObjectIdentity::versioned(
                    "s3://bucket/data.vortex",
                    "etag-v1",
                ))
                .with_cached_footer(vxf.footer().clone())
                .with_row_filter(
                    None,
                    Selection::IncludeByIndex(StrictSortedBuffer::try_new(Buffer::from_iter([
                        2_u64, 11,
                    ]))?),
                ),
            );
            let id_lazy_a = lazy_a
                .cache_identity()
                .ok_or_else(|| vortex_error::vortex_err!("missing lazy_a cache_identity"))?;
            let id_lazy_b = lazy_b
                .cache_identity()
                .ok_or_else(|| vortex_error::vortex_err!("missing lazy_b cache_identity"))?;
            assert_ne!(id_lazy_a.fingerprint_bytes(), id_lazy_b.fingerprint_bytes());

            let ordered_plan = VortexQueryPlan::build_ordered_table_plan_with_priority(
                vec![Arc::clone(&lazy_a), Arc::clone(&lazy_b)],
                root_dt,
                None,
            );
            let Plan::Concat { children, .. } = ordered_plan.as_ref() else {
                vortex_error::vortex_bail!("expected Plan::Concat for ordered table plan");
            };
            // Ordered slots claim files dynamically via `next_idx.fetch_add(1)` on expand, so
            // they must fail closed (`None`) at the slot boundary to avoid duplicate/cross-file
            // cache hits; lowered per-morsel `VortexFieldTable`s still carry exact identities.
            assert!(children[0].cache_identity().is_none());
            assert!(children[1].cache_identity().is_none());

            Ok(())
        })
    }
}
