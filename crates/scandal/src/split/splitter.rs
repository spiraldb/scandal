//! Sans-IO distributed `Splitter` (`Split`, `SplitState`, `SplitProgress`, `Splitter`) (`DESIGN.md` §1).
//!
//! Expands only the minimal `Plan::{Lazy, Concat, Indexed, Deleted}` metadata hierarchy required
//! to produce `target_splits` load-balanced `Split`s through `IoScheduler`, skipping pruned
//! files and zones via optional `Blueprint` and embedding `SplitDescriptor`s with pre-fetched
//! footer bytes for 0-redundant-GET remote execution.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use vortex_error::{VortexResult, vortex_bail};

use crate::compile::Blueprint;
use crate::io::{IoLimits, IoScheduler};
use crate::kernel::RowSet;
use crate::plan::{
    AggRequest, ColMask, DeleteSource, LazyNode, Plan, PreloadedDeletes, SeekGranularity,
};
use crate::sync::{WaitQueue, Waiter};

use super::prune::{IndexedPruneDriver, PinnedNodeFuture};
use super::window::{ResolvedDeleteSource, WindowedDeleteSource, WindowedPlan};

/// A balanced, self-contained distributed partition of a `Plan` (`DESIGN.md` §1).
#[derive(Clone, Debug)]
pub struct Split {
    /// Global ordinal row range `[start..end)` covered by this split in the root `Plan`.
    pub row_range: Range<u64>,
    /// Estimated (or exact post-prune / post-delete) surviving rows in this split.
    pub estimated_rows: u64,
    /// Self-contained executable `Plan` scoped strictly to this split's assigned rows.
    pub plan: Arc<Plan>,
}

/// Explicit observable state of [`Splitter`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SplitState {
    Pending,
    Expanding,
    Done,
}

/// Progress result returned by [`Splitter::step`].
#[derive(Debug)]
pub enum SplitProgress {
    Blocked(Waiter),
    Done(Vec<Split>),
}

/// Controls how deeply [`Splitter`] expands `Plan::Lazy` hierarchies.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum LazyExpansion {
    /// Expands `Plan::Lazy` nodes down to concrete file/chunk plans (capturing footer metadata
    /// and allowing in-process `Scan` execution directly on `Split::plan`), while keeping whole
    /// files/chunks intact whenever they already balance across `target_splits`.
    ToConcretePlans,
    /// Expands `Plan::Lazy` breadth-first level-by-level and stops expanding further `Plan::Lazy`
    /// children as soon as unfiltered segments can already balance `target_splits` (`DESIGN.md` §1).
    MinimalHierarchy,
}

/// Telemetry counters recorded by [`Splitter`] during metadata expansion and pruning.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct SplitterStats {
    pub lazy_expansions: usize,
    pub zones_evaluated: usize,
    pub segments_pruned: usize,
    pub pruned_rows: u64,
    pub delete_sources_resolved: usize,
    pub deleted_rows: u64,
}

#[derive(Debug)]
struct WakeBridge {
    queue: WaitQueue,
}

impl Wake for WakeBridge {
    fn wake(self: Arc<Self>) {
        let _ = self.queue.notify_all();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let _ = self.queue.notify_all();
    }
}

#[derive(Clone, Debug)]
struct PlanSegment {
    global_range: Range<u64>,
    source_range: Range<u64>,
    source_id: Option<Arc<str>>,
    plan: Arc<Plan>,
    pending_deletes: Option<Arc<dyn DeleteSource>>,
    deleted: Option<RowSet>,
    estimated_rows: u64,
}

impl PlanSegment {
    fn has_deletes(&self) -> bool {
        self.deleted.is_some() || self.pending_deletes.is_some()
    }
}

#[derive(Debug)]
enum FrontierSlot {
    Unresolved(PlanSegment),
    ExpandingLazy {
        seg: PlanSegment,
        task: PinnedNodeFuture<dyn LazyNode, crate::format::ScanRequest, VortexResult<Arc<Plan>>>,
    },
    PruningIndexed {
        seg: PlanSegment,
        data: Arc<Plan>,
        driver: Box<IndexedPruneDriver>,
    },
    FetchingDeletes {
        seg: PlanSegment,
        data: Arc<Plan>,
        task: PinnedNodeFuture<dyn DeleteSource, RowSet, VortexResult<RowSet>>,
    },
    Ready(PlanSegment),
}

enum SplitterPhase {
    Pending { root_plan: Arc<Plan> },
    Expanding { slots: Vec<FrontierSlot> },
    Done,
}

impl std::fmt::Debug for SplitterPhase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Pending { .. } => f.write_str("Pending"),
            Self::Expanding { slots, .. } => f
                .debug_struct("Expanding")
                .field("slots", &slots.len())
                .finish(),
            Self::Done => f.write_str("Done"),
        }
    }
}

/// Sans-IO distributed partitioner (`Scan::splitter(plan, target_splits)`).
#[derive(Debug)]
pub struct Splitter {
    target_splits: usize,
    scheduler: Arc<IoScheduler>,
    blueprint: Option<Arc<Blueprint>>,
    request: Option<Arc<crate::format::ScanRequest>>,
    cols: Option<ColMask>,
    child_sources: Vec<Arc<str>>,
    lazy_expansion: LazyExpansion,
    respect_seek_granularity: bool,
    wake_queue: WaitQueue,
    wake_bridge: Arc<WakeBridge>,
    stats: SplitterStats,
    phase: SplitterPhase,
}

impl Splitter {
    /// Creates a new `Splitter` targeting `target_splits` balanced partitions.
    #[must_use]
    pub fn new(plan: Arc<Plan>, target_splits: usize) -> Self {
        let wake_queue = WaitQueue::new();
        let wake_bridge = Arc::new(WakeBridge {
            queue: wake_queue.clone(),
        });
        Self {
            target_splits: target_splits.max(1),
            scheduler: Arc::new(IoScheduler::new(IoLimits::default(), None)),
            blueprint: None,
            request: None,
            cols: None,
            child_sources: Vec::new(),
            lazy_expansion: LazyExpansion::ToConcretePlans,
            respect_seek_granularity: true,
            wake_queue,
            wake_bridge,
            stats: SplitterStats::default(),
            phase: SplitterPhase::Pending { root_plan: plan },
        }
    }

    /// Binds an external [`IoScheduler`] for sans-IO `Lazy` / `Zoned` / `Deleted` metadata reads.
    #[must_use]
    pub fn with_scheduler(mut self, scheduler: Arc<IoScheduler>) -> Self {
        self.scheduler = scheduler;
        self
    }

    /// Attaches a compiled [`Blueprint`] to prune dead files and zones before balancing splits.
    #[must_use]
    pub fn with_blueprint(mut self, blueprint: Arc<Blueprint>) -> Self {
        self.blueprint = Some(blueprint);
        self
    }

    /// Expands lazy nodes for `request` (without its deletes, which address the rows of the
    /// node the request was made for), pruning with its blueprint.
    #[must_use]
    pub fn with_request(mut self, request: Arc<crate::format::ScanRequest>) -> Self {
        self.blueprint = Some(Arc::clone(&request.blueprint));
        self.request = Some(request);
        self
    }

    /// Overrides the `ColMask` passed into `LazyNode::expand` when no `Blueprint` is set.
    #[must_use]
    pub fn with_cols(mut self, cols: ColMask) -> Self {
        self.cols = Some(cols);
        self
    }

    /// Associates explicit `source_id`s with the top-level children of `plan` (useful for
    /// manifest-only `LazyExpansion::MinimalHierarchy` or tiny fully-preloaded test files).
    #[must_use]
    pub fn with_child_sources<I, S>(mut self, sources: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<Arc<str>>,
    {
        self.child_sources = sources.into_iter().map(Into::into).collect();
        self
    }

    /// Configures how deeply `Plan::Lazy` hierarchies are expanded.
    #[must_use]
    pub const fn with_lazy_expansion(mut self, policy: LazyExpansion) -> Self {
        self.lazy_expansion = policy;
        self
    }

    /// Configures whether `SeekGranularity::RowGroup` leaves remain indivisible at RowGroup boundaries.
    #[must_use]
    pub const fn with_respect_seek_granularity(mut self, respect: bool) -> Self {
        self.respect_seek_granularity = respect;
        self
    }

    /// Returns the current [`SplitState`].
    #[must_use]
    pub const fn state(&self) -> SplitState {
        match self.phase {
            SplitterPhase::Pending { .. } => SplitState::Pending,
            SplitterPhase::Expanding { .. } => SplitState::Expanding,
            SplitterPhase::Done => SplitState::Done,
        }
    }

    /// Returns accumulated [`SplitterStats`].
    #[must_use]
    pub const fn stats(&self) -> SplitterStats {
        self.stats
    }

    /// Returns the bound [`IoScheduler`].
    #[must_use]
    pub const fn scheduler(&self) -> &Arc<IoScheduler> {
        &self.scheduler
    }

    /// Advances sans-IO metadata expansion and split balancing by one step (`0` syscalls).
    ///
    /// Returns an error if a lazy estimate would be used as a physical row boundary.
    pub fn step(&mut self) -> VortexResult<SplitProgress> {
        let result = self.try_step();
        if result.is_err() {
            self.phase = SplitterPhase::Done;
        }
        result
    }

    fn require_extent(plan: &Plan) -> VortexResult<()> {
        if !plan.has_exact_row_count() {
            vortex_bail!("splitting requires exact physical row counts; expand lazy files first");
        }
        Ok(())
    }

    fn try_step(&mut self) -> VortexResult<SplitProgress> {
        if matches!(self.phase, SplitterPhase::Pending { .. })
            && let SplitterPhase::Pending { root_plan } =
                std::mem::replace(&mut self.phase, SplitterPhase::Done)
        {
            Self::require_extent(&root_plan)?;
            let total = root_plan.row_count();
            if total == 0 {
                return Ok(SplitProgress::Done(Vec::new()));
            }
            let slots = self.seed_initial_slots(&root_plan, total);
            self.phase = SplitterPhase::Expanding { slots };
        }

        let expand_cols = self.effective_cols();
        let has_filters = self
            .blueprint
            .as_ref()
            .is_some_and(|bp| !bp.conjuncts.is_empty());

        loop {
            let SplitterPhase::Expanding { ref mut slots } = self.phase else {
                return Ok(SplitProgress::Done(Vec::new()));
            };

            let waiter = self.wake_queue.waiter();
            let waker = Waker::from(Arc::clone(&self.wake_bridge));
            let mut cx = Context::from_waker(&waker);

            // 1. Synchronous structural expansion & task launch pass.
            Self::classify_slots(
                slots,
                self.target_splits,
                has_filters,
                self.lazy_expansion,
                self.blueprint.as_ref(),
                self.request.as_ref(),
                &expand_cols,
                &self.scheduler,
                &mut self.stats,
            )?;

            // 2. Poll all active async tasks concurrently in a single I/O wave.
            let mut any_pending = false;
            let mut made_progress = false;
            let mut next_slots = Vec::with_capacity(slots.len());

            for slot in std::mem::take(slots) {
                match slot {
                    FrontierSlot::ExpandingLazy { seg, mut task } => match task.poll(&mut cx) {
                        Poll::Ready(Ok(expanded)) => {
                            Self::require_extent(&expanded)?;
                            made_progress = true;
                            if let Some(new_seg) = Self::finish_lazy_segment(
                                seg,
                                expanded,
                                &self.scheduler,
                                &mut self.stats,
                            )? {
                                next_slots.push(FrontierSlot::Unresolved(new_seg));
                            }
                        }
                        Poll::Ready(Err(e)) => return Err(e),
                        Poll::Pending => {
                            any_pending = true;
                            next_slots.push(FrontierSlot::ExpandingLazy { seg, task });
                        }
                    },
                    FrontierSlot::PruningIndexed {
                        seg,
                        data,
                        mut driver,
                    } => match driver.poll(&mut cx, &self.scheduler) {
                        Poll::Ready(Ok(runs_opt)) => {
                            made_progress = true;
                            Self::finish_zoned_segment(
                                seg,
                                data,
                                runs_opt,
                                &mut next_slots,
                                &mut self.stats,
                            );
                        }
                        Poll::Ready(Err(e)) => return Err(e),
                        Poll::Pending => {
                            any_pending = true;
                            next_slots.push(FrontierSlot::PruningIndexed { seg, data, driver });
                        }
                    },
                    FrontierSlot::FetchingDeletes {
                        seg,
                        data,
                        mut task,
                    } => match task.poll(&mut cx) {
                        Poll::Ready(Ok(deleted)) => {
                            made_progress = true;
                            if let Some(ready_seg) =
                                Self::finish_deleted_segment(seg, data, deleted, &mut self.stats)
                            {
                                next_slots.push(FrontierSlot::Unresolved(ready_seg));
                            }
                        }
                        Poll::Ready(Err(e)) => return Err(e),
                        Poll::Pending => {
                            any_pending = true;
                            next_slots.push(FrontierSlot::FetchingDeletes { seg, data, task });
                        }
                    },
                    other => next_slots.push(other),
                }
            }
            *slots = next_slots;

            if made_progress {
                continue;
            }
            if any_pending {
                if waiter.has_advanced() {
                    continue;
                }
                return Ok(SplitProgress::Blocked(waiter));
            }
            if slots
                .iter()
                .any(|s| matches!(s, FrontierSlot::Unresolved(_)))
            {
                continue;
            }

            // All slots are `FrontierSlot::Ready` — extract segments and partition into balanced `Split`s!
            let ready_segments: Vec<PlanSegment> = std::mem::take(slots)
                .into_iter()
                .filter_map(|s| match s {
                    FrontierSlot::Ready(seg) if seg.estimated_rows > 0 => Some(seg),
                    _ => None,
                })
                .collect();
            self.phase = SplitterPhase::Done;
            let splits = self.partition_segments(ready_segments);
            return Ok(SplitProgress::Done(splits));
        }
    }

    fn effective_cols(&self) -> ColMask {
        if let Some(c) = &self.cols {
            return c.clone();
        }
        if let Some(bp) = &self.blueprint {
            return bp.masks.total_cols.clone();
        }
        ColMask::all()
    }

    fn seed_initial_slots(&self, root_plan: &Arc<Plan>, total: u64) -> Vec<FrontierSlot> {
        if let Plan::Concat { children, .. } = root_plan.as_ref()
            && !self.child_sources.is_empty()
            && self.child_sources.len() == children.len()
        {
            let mut out = Vec::with_capacity(children.len());
            let mut off = 0u64;
            for (child, src) in children.iter().zip(self.child_sources.iter()) {
                let len = child.row_count();
                let end = off.saturating_add(len);
                if len > 0 {
                    out.push(FrontierSlot::Unresolved(PlanSegment {
                        global_range: off..end,
                        source_range: 0..len,
                        source_id: Some(Arc::clone(src)),
                        plan: Arc::clone(child),
                        pending_deletes: None,
                        deleted: None,
                        estimated_rows: len,
                    }));
                }
                off = end;
            }
            return out;
        }

        let root_src = self.lookup_plan_source(root_plan);
        vec![FrontierSlot::Unresolved(PlanSegment {
            global_range: 0..total,
            source_range: 0..total,
            source_id: root_src,
            plan: Arc::clone(root_plan),
            pending_deletes: None,
            deleted: None,
            estimated_rows: total,
        })]
    }

    fn lookup_plan_source(&self, plan: &Plan) -> Option<Arc<str>> {
        let obj_id = WindowedPlan::discover_single_object(plan)?;
        let spec = self.scheduler.registration(obj_id)?;
        Some(spec.identity.location)
    }

    #[allow(clippy::too_many_arguments)]
    fn classify_slots(
        slots: &mut Vec<FrontierSlot>,
        target_splits: usize,
        has_filters: bool,
        lazy_policy: LazyExpansion,
        blueprint: Option<&Arc<Blueprint>>,
        request: Option<&Arc<crate::format::ScanRequest>>,
        expand_cols: &ColMask,
        scheduler: &Arc<IoScheduler>,
        stats: &mut SplitterStats,
    ) -> VortexResult<()> {
        // Loop synchronously to flatten `Concat`s and peel `Deleted` / `Zoned` wrappers
        // until every slot is either an active async task or `Ready`.
        loop {
            let total_est: u64 = slots.iter().map(Self::slot_estimated_rows).sum();
            let k_u64 = (target_splits as u64).max(1);
            let ideal_split_rows = total_est.div_ceil(k_u64).max(1);
            let can_stop_lazy = lazy_policy == LazyExpansion::MinimalHierarchy
                && !has_filters
                && slots.len() >= target_splits
                && slots
                    .iter()
                    .all(|s| Self::slot_estimated_rows(s) <= ideal_split_rows);

            let mut changed = false;
            let mut next = Vec::with_capacity(slots.len());

            for slot in std::mem::take(slots) {
                let FrontierSlot::Unresolved(mut seg) = slot else {
                    next.push(slot);
                    continue;
                };

                if seg.estimated_rows == 0 || seg.plan.row_count() == 0 {
                    changed = true;
                    continue;
                }

                if seg.source_id.is_none()
                    && let Some(obj_id) = WindowedPlan::discover_single_object(&seg.plan)
                    && let Some(spec) = scheduler.registration(obj_id)
                {
                    seg.source_id = Some(spec.identity.location);
                    seg.source_range = 0..seg.plan.row_count();
                }

                let plan_ref = Arc::clone(&seg.plan);
                match plan_ref.as_ref() {
                    Plan::Empty { .. } => {
                        changed = true;
                        stats.segments_pruned += 1;
                        continue;
                    }
                    Plan::Lazy(lazy) => {
                        if lazy
                            .summarize(&AggRequest::row_count())
                            .and_then(|s| s.as_primitive_opt()?.as_::<u64>())
                            == Some(0)
                        {
                            changed = true;
                            stats.segments_pruned += 1;
                            stats.pruned_rows =
                                stats.pruned_rows.saturating_add(seg.estimated_rows);
                            continue;
                        }
                        if let Some(bp) = blueprint {
                            let mut lazy_query =
                                crate::plan::ScanQuery::from_blueprint(bp, lazy.dtype());
                            if seg.has_deletes() {
                                lazy_query = lazy_query
                                    .with_compaction_allowed(false)
                                    .with_has_opaque_filters(true);
                            }
                            if lazy.prune(&lazy_query) == crate::plan::PruneDecision::Prune {
                                changed = true;
                                stats.segments_pruned += 1;
                                stats.pruned_rows =
                                    stats.pruned_rows.saturating_add(seg.estimated_rows);
                                continue;
                            }
                        }
                        if can_stop_lazy && seg.pending_deletes.is_none() {
                            next.push(FrontierSlot::Ready(seg));
                        } else {
                            changed = true;
                            stats.lazy_expansions += 1;
                            let base = match (request, blueprint) {
                                (Some(request), _) => Some((**request).clone()),
                                (None, Some(bp)) => {
                                    Some(crate::format::ScanRequest::new(Arc::clone(bp)))
                                }
                                (None, None) => {
                                    Blueprint::compile(lazy.dtype(), None, expand_cols.clone())
                                        .ok()
                                        .map(|bp| crate::format::ScanRequest::new(Arc::new(bp)))
                                }
                            };
                            let Some(mut base) = base else {
                                next.push(FrontierSlot::Ready(seg));
                                continue;
                            };
                            let lazy_arc = Arc::clone(lazy);
                            let mut query = match blueprint {
                                Some(bp) => {
                                    crate::plan::ScanQuery::from_blueprint(bp, lazy.dtype())
                                }
                                None => crate::plan::ScanQuery::from_field_masks(
                                    expand_cols.to_field_masks(lazy.dtype()),
                                ),
                            };
                            if seg.has_deletes() {
                                base.needs.row_address = true;
                                query = query
                                    .with_compaction_allowed(false)
                                    .with_has_opaque_filters(true);
                            }
                            let task = PinnedNodeFuture::new(
                                lazy_arc,
                                base.below(Arc::new(query)),
                                scheduler,
                                |node, q, io_cx| node.expand(q, io_cx),
                            );
                            next.push(FrontierSlot::ExpandingLazy { seg, task });
                        }
                    }
                    Plan::Deleted { data, deletes } => {
                        changed = true;
                        match deletes.preloaded() {
                            PreloadedDeletes::Excluded(init_mask) => {
                                if let Some(ready) =
                                    Self::apply_delete_mask(seg, Arc::clone(data), init_mask, stats)
                                {
                                    next.push(FrontierSlot::Unresolved(ready));
                                }
                            }
                            PreloadedDeletes::Included(keep) => {
                                let excluded =
                                    RowSet::from_range(0..data.row_count()).difference(keep);
                                if let Some(ready) =
                                    Self::apply_delete_mask(seg, Arc::clone(data), &excluded, stats)
                                {
                                    next.push(FrontierSlot::Unresolved(ready));
                                }
                            }
                            PreloadedDeletes::Lazy if seg.pending_deletes.is_some() => {
                                // Resolve the outer mask before descending into another source.
                                Self::finalize_or_fetch_deletes(
                                    seg,
                                    scheduler,
                                    &mut next,
                                    &mut changed,
                                );
                            }
                            PreloadedDeletes::Lazy => {
                                // Push `DeleteSource` inward past `Lazy`/`Zoned`/`Concat` so data
                                // min/max pruning runs BEFORE any delete-file I/O (`DESIGN.md` §0.8 / `R7`)!
                                seg.plan = Arc::clone(data);
                                seg.pending_deletes = Some(Arc::clone(deletes));
                                next.push(FrontierSlot::Unresolved(seg));
                            }
                        }
                    }
                    Plan::Indexed { data, evidence } => {
                        if let Some(bp) = blueprint
                            && !bp.conjuncts.is_empty()
                        {
                            changed = true;
                            let driver = IndexedPruneDriver::start(
                                Arc::clone(evidence),
                                data.row_count(),
                                Arc::clone(bp),
                                scheduler,
                            );
                            stats.zones_evaluated += driver.num_zones();
                            next.push(FrontierSlot::PruningIndexed {
                                seg,
                                data: Arc::clone(data),
                                driver: Box::new(driver),
                            });
                        } else if blueprint.is_some_and(|bp| bp.is_aggregate())
                            && seg.estimated_rows <= ideal_split_rows
                            && !Self::contains_unresolved_inner(data, false, !can_stop_lazy)
                        {
                            // Preserve outer `Plan::Indexed` for 0-I/O aggregate pushdown when whole!
                            Self::finalize_or_fetch_deletes(
                                seg,
                                scheduler,
                                &mut next,
                                &mut changed,
                            );
                        } else if Self::should_descend_concat(
                            data,
                            slots.len() + next.len(),
                            target_splits,
                            seg.estimated_rows,
                            ideal_split_rows,
                            has_filters,
                            !can_stop_lazy,
                        ) {
                            changed = true;
                            seg.plan = Arc::clone(data);
                            next.push(FrontierSlot::Unresolved(seg));
                        } else {
                            Self::finalize_or_fetch_deletes(
                                seg,
                                scheduler,
                                &mut next,
                                &mut changed,
                            );
                        }
                    }
                    Plan::Sequence(seq) => {
                        if seg.pending_deletes.is_none()
                            && (slots.len() + next.len() < target_splits
                                || seg.estimated_rows > ideal_split_rows)
                        {
                            changed = true;
                            for i in 0..seq.len() {
                                let child = seq.materialize(i, None)?;
                                Self::require_extent(&child)?;
                                // A pruned child still occupies its declared physical range.
                                Self::push_child(&seg, child, seq.child_row_range(i), &mut next)?;
                            }
                        } else {
                            Self::finalize_or_fetch_deletes(
                                seg,
                                scheduler,
                                &mut next,
                                &mut changed,
                            );
                        }
                    }
                    Plan::Concat { children, .. } => {
                        if seg.pending_deletes.is_none()
                            && Self::should_descend_concat(
                                &seg.plan,
                                slots.len() + next.len(),
                                target_splits,
                                seg.estimated_rows,
                                ideal_split_rows,
                                has_filters,
                                !can_stop_lazy,
                            )
                        {
                            changed = true;
                            let mut start = 0u64;
                            for child in children {
                                let end = start.saturating_add(child.row_count());
                                Self::push_child(&seg, Arc::clone(child), start..end, &mut next)?;
                                start = end;
                            }
                        } else if seg.pending_deletes.is_some()
                            && Self::contains_unresolved_inner(&seg.plan, has_filters, true)
                        {
                            changed = true;
                            let inner_plan = Arc::clone(&seg.plan);
                            Self::finalize_or_fetch_deletes_plan(
                                seg, inner_plan, scheduler, &mut next,
                            );
                        } else {
                            Self::finalize_or_fetch_deletes(
                                seg,
                                scheduler,
                                &mut next,
                                &mut changed,
                            );
                        }
                    }
                    Plan::Struct { .. }
                    | Plan::Leaf(_)
                    | Plan::Dict { .. }
                    | Plan::List { .. }
                    | Plan::Nested(_) => {
                        Self::finalize_or_fetch_deletes(seg, scheduler, &mut next, &mut changed);
                    }
                }
            }

            *slots = next;
            if !changed {
                return Ok(());
            }
        }
    }

    fn finalize_or_fetch_deletes(
        seg: PlanSegment,
        scheduler: &Arc<IoScheduler>,
        next: &mut Vec<FrontierSlot>,
        changed: &mut bool,
    ) {
        if seg.pending_deletes.is_some() {
            *changed = true;
            let data = Arc::clone(&seg.plan);
            Self::finalize_or_fetch_deletes_plan(seg, data, scheduler, next);
        } else {
            next.push(FrontierSlot::Ready(seg));
        }
    }

    fn finalize_or_fetch_deletes_plan(
        mut seg: PlanSegment,
        data: Arc<Plan>,
        scheduler: &Arc<IoScheduler>,
        next: &mut Vec<FrontierSlot>,
    ) {
        let Some(del_src) = seg.pending_deletes.take() else {
            next.push(FrontierSlot::Ready(seg));
            return;
        };
        let surviving = RowSet::from_range(0..data.row_count());
        let task = PinnedNodeFuture::new(del_src, surviving, scheduler, |ds, surv, io_cx| {
            ds.fetch_deleted(surv, io_cx)
        });
        next.push(FrontierSlot::FetchingDeletes { seg, data, task });
    }

    fn should_descend_concat(
        plan: &Plan,
        current_count: usize,
        target_splits: usize,
        seg_rows: u64,
        ideal_split_rows: u64,
        has_filters: bool,
        expand_lazy: bool,
    ) -> bool {
        if Self::contains_unresolved_inner(plan, has_filters, expand_lazy) {
            return true;
        }
        if let Plan::Sequence(seq) = plan {
            if seq.is_empty() {
                return false;
            }
            if seq.len() == 1 {
                return seq.materialize(0, None).ok().is_some_and(|c| {
                    Self::should_descend_concat(
                        &c,
                        current_count,
                        target_splits,
                        seg_rows,
                        ideal_split_rows,
                        has_filters,
                        expand_lazy,
                    )
                });
            }
            return current_count < target_splits || seg_rows > ideal_split_rows;
        }
        if let Plan::Concat { children, .. } = plan {
            if children.len() <= 1 {
                return children.first().is_some_and(|c| {
                    Self::should_descend_concat(
                        c,
                        current_count,
                        target_splits,
                        seg_rows,
                        ideal_split_rows,
                        has_filters,
                        expand_lazy,
                    )
                });
            }
            return current_count < target_splits || seg_rows > ideal_split_rows;
        }
        false
    }

    fn contains_unresolved_inner(plan: &Plan, has_filters: bool, expand_lazy: bool) -> bool {
        match plan {
            Plan::Lazy(_) => expand_lazy,
            Plan::Deleted { .. } => true,
            Plan::Indexed { data, .. } => {
                has_filters || Self::contains_unresolved_inner(data, has_filters, expand_lazy)
            }
            Plan::Concat { children, .. } => children
                .iter()
                .any(|c| Self::contains_unresolved_inner(c, has_filters, expand_lazy)),
            _ => false,
        }
    }

    fn push_child(
        parent: &PlanSegment,
        child: Arc<Plan>,
        rows: Range<u64>,
        out: &mut Vec<FrontierSlot>,
    ) -> VortexResult<()> {
        let count = child.row_count();
        if count == 0 {
            return Ok(());
        }
        if parent.deleted.is_some() && rows.end.checked_sub(rows.start) != Some(count) {
            vortex_bail!("sequence child changed physical row count under positional deletes");
        }
        let deleted = parent
            .deleted
            .as_ref()
            .map(|d| WindowedPlan::slice_row_set(d, &rows))
            .filter(|d| !d.is_empty());
        let estimated_rows = count.saturating_sub(deleted.as_ref().map_or(0, RowSet::len));
        if estimated_rows > 0 {
            let global = parent.global_range.start;
            let source = parent.source_range.start;
            out.push(FrontierSlot::Unresolved(PlanSegment {
                global_range: global.saturating_add(rows.start)
                    ..global.saturating_add(rows.end).min(parent.global_range.end),
                source_range: if parent.source_id.is_some() {
                    source.saturating_add(rows.start)..source.saturating_add(rows.end)
                } else {
                    0..count
                },
                source_id: parent.source_id.clone(),
                plan: child,
                pending_deletes: None,
                deleted,
                estimated_rows,
            }));
        }
        Ok(())
    }

    fn finish_lazy_segment(
        mut seg: PlanSegment,
        expanded: Arc<Plan>,
        scheduler: &Arc<IoScheduler>,
        stats: &mut SplitterStats,
    ) -> VortexResult<Option<PlanSegment>> {
        let orig_rows = seg.plan.row_count();
        let new_rows = expanded.row_count();
        if new_rows == 0 {
            stats.segments_pruned += 1;
            stats.pruned_rows = stats.pruned_rows.saturating_add(orig_rows);
            return Ok(None);
        }
        if seg.has_deletes() && new_rows != orig_rows {
            vortex_bail!(
                "lazy expansion changed physical row count under positional deletes from {orig_rows} to {new_rows}"
            );
        }
        if new_rows < orig_rows {
            stats.pruned_rows = stats.pruned_rows.saturating_add(orig_rows - new_rows);
        }
        if seg.source_id.is_none()
            && let Some(obj_id) = WindowedPlan::discover_single_object(&expanded)
            && let Some(spec) = scheduler.registration(obj_id)
        {
            seg.source_id = Some(spec.identity.location);
        }
        let g_end = seg
            .global_range
            .start
            .saturating_add(new_rows)
            .min(seg.global_range.end);
        seg.global_range = seg.global_range.start..g_end;
        seg.source_range = 0..new_rows;
        seg.plan = expanded;
        seg.estimated_rows = new_rows.saturating_sub(seg.deleted.as_ref().map_or(0, RowSet::len));
        Ok(Some(seg))
    }

    fn finish_zoned_segment(
        mut seg: PlanSegment,
        data: Arc<Plan>,
        runs_opt: Option<Vec<Range<u64>>>,
        next_slots: &mut Vec<FrontierSlot>,
        stats: &mut SplitterStats,
    ) {
        let full_rows = data.row_count();
        let Some(runs) = runs_opt else {
            // All zones survived!
            seg.plan = data;
            next_slots.push(FrontierSlot::Unresolved(seg));
            return;
        };
        if runs.is_empty() {
            stats.segments_pruned += 1;
            stats.pruned_rows = stats.pruned_rows.saturating_add(full_rows);
            return;
        }
        let live_total: u64 = runs.iter().map(|r| r.end.saturating_sub(r.start)).sum();
        stats.pruned_rows = stats
            .pruned_rows
            .saturating_add(full_rows.saturating_sub(live_total));

        // A lazy or opaque node cannot be sliced until expansion. Keep its
        // original coordinate system and carry pruning as a physical mask.
        if Self::has_opaque_window(&data) {
            let excluded = RowSet::from_range(0..full_rows).difference(&RowSet::from_ranges(runs));
            let mask = seg
                .deleted
                .take()
                .map_or_else(|| excluded.clone(), |old| old.union(&excluded));
            seg.estimated_rows = full_rows.saturating_sub(mask.len());
            if seg.estimated_rows > 0 {
                seg.deleted = Some(mask);
                seg.plan = data;
                next_slots.push(FrontierSlot::Unresolved(seg));
            }
            return;
        }

        for r in runs {
            let r_len = r.end - r.start;
            let g_lo = seg.global_range.start.saturating_add(r.start);
            let g_hi = seg
                .global_range
                .start
                .saturating_add(r.end)
                .min(seg.global_range.end);
            let s_lo = seg.source_range.start.saturating_add(r.start);
            let s_hi = s_lo.saturating_add(r_len);
            let sliced_plan = WindowedPlan::slice(&data, r.clone());
            let sliced_pending_del = seg.pending_deletes.as_ref().map(|source| {
                Arc::new(WindowedDeleteSource::new(Arc::clone(source), r.clone()))
                    as Arc<dyn DeleteSource>
            });
            let sliced_del = seg
                .deleted
                .as_ref()
                .map(|d| WindowedPlan::slice_row_set(d, &r))
                .filter(|d| !d.is_empty());
            let est = r_len.saturating_sub(sliced_del.as_ref().map_or(0, RowSet::len));
            if est > 0 {
                next_slots.push(FrontierSlot::Unresolved(PlanSegment {
                    global_range: g_lo..g_hi.max(g_lo),
                    source_range: s_lo..s_hi,
                    source_id: seg.source_id.clone(),
                    plan: sliced_plan,
                    pending_deletes: sliced_pending_del,
                    deleted: sliced_del,
                    estimated_rows: est,
                }));
            }
        }
    }

    fn finish_deleted_segment(
        seg: PlanSegment,
        data: Arc<Plan>,
        deleted: RowSet,
        stats: &mut SplitterStats,
    ) -> Option<PlanSegment> {
        stats.delete_sources_resolved += 1;
        Self::apply_delete_mask(seg, data, &deleted, stats)
    }

    fn apply_delete_mask(
        mut seg: PlanSegment,
        data: Arc<Plan>,
        mask: &RowSet,
        stats: &mut SplitterStats,
    ) -> Option<PlanSegment> {
        let total = data.row_count();
        let valid_domain = RowSet::from_range(0..total);
        let previously_deleted = seg.deleted.as_ref().map_or(0, RowSet::len);
        let merged_del = match seg.deleted.take() {
            Some(prev) => prev.union(&mask.intersect(&valid_domain)),
            None => mask.intersect(&valid_domain),
        };
        let del_count = merged_del.len();
        stats.deleted_rows = stats
            .deleted_rows
            .saturating_add(del_count - previously_deleted);
        if del_count >= total {
            stats.segments_pruned += 1;
            return None;
        }
        seg.plan = data;
        seg.estimated_rows = total - del_count;
        seg.deleted = (!merged_del.is_empty()).then_some(merged_del);
        Some(seg)
    }

    fn slot_estimated_rows(slot: &FrontierSlot) -> u64 {
        match slot {
            FrontierSlot::Unresolved(s)
            | FrontierSlot::ExpandingLazy { seg: s, .. }
            | FrontierSlot::PruningIndexed { seg: s, .. }
            | FrontierSlot::FetchingDeletes { seg: s, .. }
            | FrontierSlot::Ready(s) => s.estimated_rows,
        }
    }

    fn partition_segments(&self, segments: Vec<PlanSegment>) -> Vec<Split> {
        let mut remaining_rows: u64 = segments.iter().map(|s| s.estimated_rows).sum();
        if remaining_rows == 0 || segments.is_empty() {
            return Vec::new();
        }
        let target_k = usize::try_from((self.target_splits as u64).min(remaining_rows))
            .unwrap_or(self.target_splits)
            .max(1);

        let mut queue: VecDeque<PlanSegment> = segments.into_iter().collect();
        let mut splits = Vec::with_capacity(target_k);

        for split_idx in 0..target_k {
            if queue.is_empty() || remaining_rows == 0 {
                break;
            }
            let splits_left = (target_k - split_idx) as u64;
            let want = if splits_left <= 1 {
                remaining_rows
            } else {
                remaining_rows.div_ceil(splits_left).max(1)
            };

            let mut bucket: Vec<PlanSegment> = Vec::new();
            let mut bucket_rows = 0u64;

            while let Some(seg) = queue.pop_front() {
                if splits_left == 1 || bucket_rows + seg.estimated_rows <= want {
                    bucket_rows += seg.estimated_rows;
                    bucket.push(seg);
                    if splits_left > 1 && bucket_rows >= want {
                        break;
                    }
                    continue;
                }

                let needed = want - bucket_rows;
                if needed > 0 && self.can_sub_slice(&seg) {
                    let (left, right) = Self::split_segment_at_live_rows(seg, needed);
                    bucket_rows += left.estimated_rows;
                    bucket.push(left);
                    if right.estimated_rows > 0 {
                        queue.push_front(right);
                    }
                    break;
                }

                // Indivisible segment (`SeekGranularity::RowGroup` or unexpanded `Lazy`):
                if bucket.is_empty() {
                    bucket_rows += seg.estimated_rows;
                    bucket.push(seg);
                    break;
                }
                let overshoot = (bucket_rows + seg.estimated_rows) - want;
                let undershoot = want - bucket_rows;
                let enough_left_after = (queue.len() as u64) >= (splits_left - 1);
                if overshoot <= undershoot && enough_left_after {
                    bucket_rows += seg.estimated_rows;
                    bucket.push(seg);
                } else {
                    queue.push_front(seg);
                }
                break;
            }

            if !bucket.is_empty() {
                remaining_rows = remaining_rows.saturating_sub(bucket_rows);
                splits.push(self.build_split_from_bucket(bucket, bucket_rows));
            }
        }

        // Attach any trailing indivisible remainder into the final split so `splits.len() <= target_splits`.
        if !queue.is_empty() {
            let tail_segs: Vec<PlanSegment> = queue.into_iter().collect();
            let tail_rows: u64 = tail_segs.iter().map(|s| s.estimated_rows).sum();
            if splits.len() < self.target_splits {
                splits.push(self.build_split_from_bucket(tail_segs, tail_rows));
            } else if let Some(last) = splits.last_mut() {
                let tail_split = self.build_split_from_bucket(tail_segs, tail_rows);
                last.row_range = last.row_range.start..tail_split.row_range.end;
                last.estimated_rows += tail_split.estimated_rows;
                let dtype = WindowedPlan::dtype(&last.plan);
                let combined_rows = last.plan.row_count() + tail_split.plan.row_count();
                last.plan = Arc::new(Plan::Concat {
                    row_count: combined_rows,
                    dtype,
                    children: vec![Arc::clone(&last.plan), tail_split.plan],
                });
            }
        }

        splits
    }

    fn has_opaque_window(plan: &Plan) -> bool {
        match plan {
            Plan::Lazy(_) | Plan::Nested(_) => true,
            Plan::Deleted { data, .. } | Plan::Indexed { data, .. } => {
                Self::has_opaque_window(data)
            }
            Plan::Dict { codes, .. } => Self::has_opaque_window(codes),
            Plan::Concat { children, .. } => {
                children.iter().any(|child| Self::has_opaque_window(child))
            }
            Plan::List {
                offsets, validity, ..
            } => {
                Self::has_opaque_window(offsets)
                    || validity.as_deref().is_some_and(Self::has_opaque_window)
            }
            Plan::Empty { .. } | Plan::Struct { .. } | Plan::Leaf(_) | Plan::Sequence(_) => false,
        }
    }

    fn can_sub_slice(&self, seg: &PlanSegment) -> bool {
        if Self::has_opaque_window(&seg.plan) {
            return false;
        }
        if !self.respect_seek_granularity {
            return true;
        }
        WindowedPlan::seek_granularity(&seg.plan) == SeekGranularity::Row
    }

    fn split_segment_at_live_rows(seg: PlanSegment, live_take: u64) -> (PlanSegment, PlanSegment) {
        let total_phys = seg.plan.row_count();
        let cut = match &seg.deleted {
            None => live_take.min(total_phys),
            Some(del) => find_physical_cut_for_live_rows(total_phys, del, live_take),
        };

        let left_plan = WindowedPlan::slice(&seg.plan, 0..cut);
        let right_plan = WindowedPlan::slice(&seg.plan, cut..total_phys);

        let left_del = seg
            .deleted
            .as_ref()
            .map(|d| WindowedPlan::slice_row_set(d, &(0..cut)))
            .filter(|d| !d.is_empty());
        let right_del = seg
            .deleted
            .as_ref()
            .map(|d| WindowedPlan::slice_row_set(d, &(cut..total_phys)))
            .filter(|d| !d.is_empty());

        let left_est = cut.saturating_sub(left_del.as_ref().map_or(0, RowSet::len));
        let right_est =
            (total_phys - cut).saturating_sub(right_del.as_ref().map_or(0, RowSet::len));

        let g_mid = seg
            .global_range
            .start
            .saturating_add(cut)
            .min(seg.global_range.end);
        let s_mid = seg.source_range.start.saturating_add(cut);

        let left = PlanSegment {
            global_range: seg.global_range.start..g_mid,
            source_range: seg.source_range.start..s_mid,
            source_id: seg.source_id.clone(),
            plan: left_plan,
            pending_deletes: None,
            deleted: left_del,
            estimated_rows: left_est,
        };
        let right = PlanSegment {
            global_range: g_mid..seg.global_range.end,
            source_range: s_mid..seg.source_range.end,
            source_id: seg.source_id,
            plan: right_plan,
            pending_deletes: None,
            deleted: right_del,
            estimated_rows: right_est,
        };
        (left, right)
    }

    fn build_split_from_bucket(&self, bucket: Vec<PlanSegment>, estimated_rows: u64) -> Split {
        let g_start = bucket.first().map_or(0, |s| s.global_range.start);
        let g_end = bucket.last().map_or(g_start, |s| s.global_range.end);

        let mut children: Vec<Arc<Plan>> = Vec::with_capacity(bucket.len());

        for seg in bucket {
            let node_plan = match seg.deleted {
                Some(del) if !del.is_empty() => Arc::new(Plan::Deleted {
                    data: seg.plan,
                    deletes: Arc::new(ResolvedDeleteSource::new(del)),
                }),
                _ => seg.plan,
            };
            children.push(node_plan);
        }

        let plan = if children.len() == 1
            && let Some(only) = children.pop()
        {
            only
        } else {
            let dtype = children
                .first()
                .map_or(vortex_array::dtype::DType::Null, |p| WindowedPlan::dtype(p));
            let total_rows: u64 = children.iter().map(|c| c.row_count()).sum();
            Arc::new(Plan::Concat {
                row_count: total_rows,
                dtype,
                children,
            })
        };

        Split {
            row_range: g_start..g_end,
            estimated_rows,
            plan,
        }
    }
}

fn find_physical_cut_for_live_rows(total_phys: u64, deleted: &RowSet, live_take: u64) -> u64 {
    if live_take == 0 {
        return 0;
    }
    let live_set = RowSet::from_range(0..total_phys).difference(deleted);
    let mut rem = live_take;
    for run in live_set.to_runs_vec() {
        let r_len = run.end - run.start;
        if rem <= r_len {
            return run.start + rem;
        }
        rem -= r_len;
    }
    total_phys
}

#[cfg(test)]
mod tests;
