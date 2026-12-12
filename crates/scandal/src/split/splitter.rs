//! Sans-IO distributed `Splitter` (`Split`, `SplitState`, `SplitProgress`, `Splitter`) (`DESIGN.md` §1).
//!
//! Expands only the minimal `Plan::{Lazy, RowSequence, Indexed, Deleted}` metadata hierarchy required
//! to produce `target_splits` load-balanced `Split`s through `IoScheduler`, skipping pruned
//! files and zones via optional `Blueprint` and embedding `SplitDescriptor`s with pre-fetched
//! footer bytes for 0-redundant-GET remote execution.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use vortex_error::{VortexResult, vortex_bail};

use crate::compile::Blueprint;
use crate::format::ScanRequest;
use crate::io::{IoLimits, IoScheduler};
use crate::kernel::RowSet;
use crate::plan::{
    AggRequest, ColMask, DeleteSource, NodeTask, Plan, PreloadedDeletes, RowSequence, RowSpan,
    SeekGranularity, SelectedPartition,
};
use crate::sync::{WaitQueue, Waiter};

use super::prune::IndexedPruneDriver;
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
    /// Fully pruned segments. With explicit child sources this counts whole
    /// sources, independently of how many zones were rejected inside each.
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
        task: NodeTask<VortexResult<Arc<Plan>>>,
    },
    PruningIndexed {
        seg: PlanSegment,
        data: Arc<Plan>,
        driver: Box<IndexedPruneDriver>,
    },
    FetchingDeletes {
        seg: PlanSegment,
        data: Arc<Plan>,
        task: NodeTask<VortexResult<RowSet>>,
    },
    Ready(PlanSegment),
}

enum SplitterPhase {
    Pending {
        root_plan: Arc<Plan>,
    },
    Expanding {
        slots: Vec<FrontierSlot>,
        source_count: Option<usize>,
    },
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
    request: Option<Arc<ScanRequest>>,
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
        let Some(request) = self.request.take() else {
            return self.with_request(Arc::new(ScanRequest::new(blueprint)));
        };
        let request = Arc::unwrap_or_clone(request).with_blueprint(blueprint);
        self.with_request(Arc::new(request))
    }

    /// Expands lazy nodes for `request` (without its deletes, which address the rows of the
    /// node the request was made for), pruning with its blueprint.
    #[must_use]
    pub fn with_request(mut self, request: Arc<ScanRequest>) -> Self {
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

    fn require_extent(plan: &Plan) -> VortexResult<u64> {
        let Some(count) = plan.row_domain().exact_count() else {
            vortex_bail!("splitting requires exact physical row counts; expand lazy files first");
        };
        Ok(count)
    }

    fn try_step(&mut self) -> VortexResult<SplitProgress> {
        if matches!(self.phase, SplitterPhase::Pending { .. })
            && let SplitterPhase::Pending { root_plan } =
                std::mem::replace(&mut self.phase, SplitterPhase::Done)
        {
            let total = Self::require_extent(&root_plan)?;
            if total == 0 {
                return Ok(SplitProgress::Done(Vec::new()));
            }
            let (slots, source_count) = self.seed_initial_slots(&root_plan, total)?;
            self.phase = SplitterPhase::Expanding {
                slots,
                source_count,
            };
        }

        let expand_cols = self.cols.clone().unwrap_or_else(ColMask::all);
        loop {
            let SplitterPhase::Expanding {
                ref mut slots,
                source_count,
            } = self.phase
            else {
                return Ok(SplitProgress::Done(Vec::new()));
            };

            let waiter = self.wake_queue.waiter();
            let waker = Waker::from(Arc::clone(&self.wake_bridge));
            let mut cx = Context::from_waker(&waker);

            // 1. Synchronous structural expansion & task launch pass.
            Self::classify_slots(
                slots,
                self.target_splits,
                self.lazy_expansion,
                self.request.as_deref(),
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
                            )?;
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
            if let Some(count) = source_count {
                // A source may lose all its zones in separate I/O waves. Count
                // it once, using its physical origin even if paths repeat.
                let origin = |s: &PlanSegment| s.global_range.start - s.source_range.start;
                let surviving = ready_segments
                    .chunk_by(|a, b| origin(a) == origin(b))
                    .count();
                self.stats.segments_pruned = count - surviving;
            }
            self.phase = SplitterPhase::Done;
            let splits = self.partition_segments(ready_segments)?;
            return Ok(SplitProgress::Done(splits));
        }
    }

    fn seed_initial_slots(
        &self,
        root_plan: &Arc<Plan>,
        total: u64,
    ) -> VortexResult<(Vec<FrontierSlot>, Option<usize>)> {
        if let Plan::RowSequence(seq) = root_plan.as_ref()
            && !self.child_sources.is_empty()
            && self.child_sources.len() == seq.region_count()
        {
            let mut out = Vec::with_capacity(seq.region_count());
            for part in seq.selected(&RowSet::from_range(0..total)) {
                let part = part?;
                let child = part.materialize(None)?;
                if child.is_proven_empty() {
                    continue;
                }
                let len = part.span.row_count();
                out.push(FrontierSlot::Unresolved(PlanSegment {
                    global_range: part.span.rows(),
                    source_range: 0..len,
                    source_id: Some(Arc::clone(&self.child_sources[part.index])),
                    plan: child,
                    pending_deletes: None,
                    deleted: None,
                    estimated_rows: len,
                }));
            }
            return Ok((out, Some(seq.region_count())));
        }

        let root_src = self.lookup_plan_source(root_plan);
        Ok((
            vec![FrontierSlot::Unresolved(PlanSegment {
                global_range: 0..total,
                source_range: 0..total,
                source_id: root_src,
                plan: Arc::clone(root_plan),
                pending_deletes: None,
                deleted: None,
                estimated_rows: total,
            })],
            None,
        ))
    }

    fn lookup_plan_source(&self, plan: &Plan) -> Option<Arc<str>> {
        let obj_id = WindowedPlan::discover_single_object(plan)?;
        let spec = self.scheduler.registration(obj_id)?;
        Some(spec.identity.location)
    }

    fn classify_slots(
        slots: &mut Vec<FrontierSlot>,
        target_splits: usize,
        lazy_policy: LazyExpansion,
        request: Option<&ScanRequest>,
        expand_cols: &ColMask,
        scheduler: &Arc<IoScheduler>,
        stats: &mut SplitterStats,
    ) -> VortexResult<()> {
        let blueprint = request.map(|req| &req.blueprint);
        let has_filters = blueprint.is_some_and(|bp| !bp.conjuncts.is_empty());
        // Loop synchronously to flatten row sequences and peel `Deleted` / `Zoned` wrappers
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

            let mut pending = std::mem::take(slots).into_iter();
            while let Some(slot) = pending.next() {
                let current_count = next.len() + 1 + pending.len();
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
                        let bound = request.map(|req| {
                            crate::format::Expansion::snapshot(req, lazy.dtype())
                                .residual(&req.blueprint.residuals(&[]), seg.has_deletes())
                        });
                        if let Some(query) = &bound
                            && lazy.prune(query) == crate::plan::PruneDecision::Prune
                        {
                            changed = true;
                            stats.segments_pruned += 1;
                            stats.pruned_rows =
                                stats.pruned_rows.saturating_add(seg.estimated_rows);
                            continue;
                        }
                        if can_stop_lazy && seg.pending_deletes.is_none() {
                            next.push(FrontierSlot::Ready(seg));
                        } else {
                            changed = true;
                            stats.lazy_expansions += 1;
                            let mut base = match bound {
                                Some(region) => region.into_request().after_file_expansion(),
                                None => {
                                    // An empty projection still produces rows. An
                                    // empty pruning-only query means no work.
                                    let Ok(bp) =
                                        Blueprint::compile(lazy.dtype(), None, expand_cols.clone())
                                    else {
                                        next.push(FrontierSlot::Ready(seg));
                                        continue;
                                    };
                                    let request = ScanRequest::new(Arc::new(bp));
                                    if seg.has_deletes() {
                                        request.for_window(lazy.dtype())
                                    } else {
                                        request
                                    }
                                }
                            };
                            // Split ranges always address the original physical file, even
                            // when this query has no delete vector.
                            base.spec.needs.row_address = true;
                            let task = NodeTask::new(
                                Arc::clone(lazy),
                                base,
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
                                // Push `DeleteSource` inward past `Lazy`/`Zoned`/`RowSequence` so data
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
                            && let Some(driver) = IndexedPruneDriver::start(
                                Arc::clone(evidence),
                                data,
                                Arc::clone(bp),
                                scheduler,
                            )
                        {
                            changed = true;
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
                        } else if Self::should_descend_sequence(
                            data,
                            current_count,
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
                    Plan::RowSequence(seq) => {
                        if let RowSequence::OnDemand(_) = seq
                            && (lazy_policy == LazyExpansion::MinimalHierarchy
                                || !seq.may_open_files())
                            && !has_filters
                            && !seg.has_deletes()
                            && seq.region_count() > target_splits
                        {
                            // Cut a large virtual sequence at physical child boundaries. The
                            // resulting windows still resolve their descriptors on demand.
                            let runs =
                                usize::try_from(seg.estimated_rows.div_ceil(ideal_split_rows))
                                    .unwrap_or(target_splits);
                            let global = RowSpan::new(seg.global_range);
                            let source = RowSpan::new(seg.source_range);
                            for (plan, rows) in seg.plan.split_runs(runs, None)? {
                                if rows.is_empty() {
                                    continue;
                                }
                                next.push(FrontierSlot::Ready(PlanSegment {
                                    global_range: global.to_parent(rows.clone()),
                                    source_range: source.to_parent(rows.clone()),
                                    estimated_rows: rows.end - rows.start,
                                    source_id: seg.source_id.clone(),
                                    plan,
                                    pending_deletes: None,
                                    deleted: None,
                                }));
                            }
                        } else if seg.pending_deletes.is_none()
                            && (seg.has_deletes() && matches!(seq, RowSequence::OnDemand(_))
                                || Self::should_descend_sequence(
                                    &seg.plan,
                                    current_count,
                                    target_splits,
                                    seg.estimated_rows,
                                    ideal_split_rows,
                                    has_filters,
                                    !can_stop_lazy,
                                ))
                        {
                            changed = true;
                            let mut live = RowSet::from_range(0..seq.row_count());
                            if let Some(deleted) = &seg.deleted {
                                live = live.difference(deleted);
                            }
                            for part in seq.selected(&live) {
                                let part = part?;
                                let child = part.materialize(None)?;
                                if !child.is_proven_empty() {
                                    Self::push_child(&seg, child, &part, &mut next);
                                }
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
        let task = NodeTask::new(del_src, surviving, scheduler, |ds, surv, io_cx| {
            ds.fetch_deleted(surv, io_cx)
        });
        next.push(FrontierSlot::FetchingDeletes { seg, data, task });
    }

    fn should_descend_sequence(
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
        let Plan::RowSequence(seq) = plan else {
            return false;
        };
        // Look through stored singletons without opening deferred descriptors.
        if let RowSequence::Stored(children) = seq
            && let [only] = &children[..]
        {
            return Self::should_descend_sequence(
                only,
                current_count,
                target_splits,
                seg_rows,
                ideal_split_rows,
                has_filters,
                expand_lazy,
            );
        }
        seq.region_count() > 0 && (current_count < target_splits || seg_rows > ideal_split_rows)
    }

    fn contains_unresolved_inner(plan: &Plan, has_filters: bool, expand_lazy: bool) -> bool {
        match plan {
            Plan::Lazy(_) => expand_lazy,
            Plan::Deleted { .. } => true,
            Plan::Indexed { data, .. } => {
                has_filters || Self::contains_unresolved_inner(data, has_filters, expand_lazy)
            }
            Plan::RowSequence(RowSequence::Stored(children)) => children
                .iter()
                .any(|c| Self::contains_unresolved_inner(c, has_filters, expand_lazy)),
            Plan::RowSequence(RowSequence::OnDemand(source)) => {
                has_filters || (expand_lazy && source.may_open_files())
            }
            _ => false,
        }
    }

    fn push_child(
        parent: &PlanSegment,
        child: Arc<Plan>,
        part: &SelectedPartition<'_>,
        out: &mut Vec<FrontierSlot>,
    ) {
        let span = part.span;
        let count = span.row_count();
        let estimated_rows = part.rows.len();
        let deleted =
            (estimated_rows < count).then(|| RowSet::from_range(0..count).difference(&part.rows));
        out.push(FrontierSlot::Unresolved(PlanSegment {
            global_range: RowSpan::new(parent.global_range.clone()).to_parent(span.rows()),
            source_range: if parent.source_id.is_some() {
                RowSpan::new(parent.source_range.clone()).to_parent(span.rows())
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

    fn finish_lazy_segment(
        mut seg: PlanSegment,
        expanded: Arc<Plan>,
        scheduler: &Arc<IoScheduler>,
        stats: &mut SplitterStats,
    ) -> VortexResult<Option<PlanSegment>> {
        let orig_rows = seg.plan.row_count();
        let new_rows = Self::require_extent(&expanded)?;
        if new_rows == 0 {
            stats.segments_pruned += 1;
            stats.pruned_rows = stats.pruned_rows.saturating_add(orig_rows);
            return Ok(None);
        }
        if new_rows != orig_rows {
            vortex_bail!(
                "lazy expansion changed physical row count from {orig_rows} to {new_rows}"
            );
        }
        if seg.source_id.is_none()
            && let Some(obj_id) = WindowedPlan::discover_single_object(&expanded)
            && let Some(spec) = scheduler.registration(obj_id)
        {
            seg.source_id = Some(spec.identity.location);
        }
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
    ) -> VortexResult<()> {
        let full_rows = data.row_count();
        let Some(runs) = runs_opt else {
            // All zones survived!
            seg.plan = data;
            next_slots.push(FrontierSlot::Unresolved(seg));
            return Ok(());
        };
        if runs.is_empty() {
            stats.segments_pruned += 1;
            stats.pruned_rows = stats.pruned_rows.saturating_add(full_rows);
            return Ok(());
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
            return Ok(());
        }

        let global = RowSpan::new(seg.global_range);
        let source = RowSpan::new(seg.source_range);
        for r in runs {
            let span = RowSpan::new(r.clone());
            let sliced_plan = WindowedPlan::slice(&data, r.clone())?;
            let sliced_pending_del = seg.pending_deletes.as_ref().map(|source| {
                Arc::new(WindowedDeleteSource::new(Arc::clone(source), r.clone()))
                    as Arc<dyn DeleteSource>
            });
            let sliced_del = seg
                .deleted
                .as_ref()
                .map(|d| span.local_selection(d))
                .filter(|d| !d.is_empty());
            let est = span
                .row_count()
                .saturating_sub(sliced_del.as_ref().map_or(0, RowSet::len));
            if est > 0 {
                next_slots.push(FrontierSlot::Unresolved(PlanSegment {
                    global_range: global.to_parent(span.rows()),
                    source_range: source.to_parent(span.rows()),
                    source_id: seg.source_id.clone(),
                    plan: sliced_plan,
                    pending_deletes: sliced_pending_del,
                    deleted: sliced_del,
                    estimated_rows: est,
                }));
            }
        }
        Ok(())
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

    fn partition_segments(&self, segments: Vec<PlanSegment>) -> VortexResult<Vec<Split>> {
        let mut remaining_rows: u64 = segments.iter().map(|s| s.estimated_rows).sum();
        if remaining_rows == 0 || segments.is_empty() {
            return Ok(Vec::new());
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
                if needed > 0 && self.can_sub_slice(&seg, needed)? {
                    let (left, right) = Self::split_segment_at_live_rows(seg, needed)?;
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
                splits.push(Self::build_split_from_bucket(bucket, bucket_rows)?);
            }
        }

        // Attach any trailing indivisible remainder into the final split so `splits.len() <= target_splits`.
        if !queue.is_empty() {
            let tail_segs: Vec<PlanSegment> = queue.into_iter().collect();
            let tail_rows: u64 = tail_segs.iter().map(|s| s.estimated_rows).sum();
            if splits.len() < self.target_splits {
                splits.push(Self::build_split_from_bucket(tail_segs, tail_rows)?);
            } else if let Some(last) = splits.last_mut() {
                let tail_split = Self::build_split_from_bucket(tail_segs, tail_rows)?;
                last.row_range = last.row_range.start..tail_split.row_range.end;
                last.estimated_rows += tail_split.estimated_rows;
                let dtype = last.plan.dtype().clone();
                last.plan = Plan::try_from_partitions(
                    dtype,
                    vec![Arc::clone(&last.plan), tail_split.plan],
                )?;
            }
        }

        Ok(splits)
    }

    fn has_opaque_window(plan: &Plan) -> bool {
        match plan {
            Plan::Lazy(_) | Plan::Nested(_) => true,
            Plan::Deleted { data, .. } | Plan::Indexed { data, .. } => {
                Self::has_opaque_window(data)
            }
            Plan::Dict { codes, .. } => Self::has_opaque_window(codes),
            Plan::RowSequence(RowSequence::Stored(children)) => {
                children.iter().any(|child| Self::has_opaque_window(child))
            }
            Plan::List {
                mapping, validity, ..
            } => {
                mapping.columns().any(|p| Self::has_opaque_window(p))
                    || validity.as_deref().is_some_and(Self::has_opaque_window)
            }
            Plan::Empty { .. }
            | Plan::Struct { .. }
            | Plan::Leaf(_)
            | Plan::RowSequence(RowSequence::OnDemand(_)) => false,
        }
    }

    fn can_sub_slice(&self, seg: &PlanSegment, needed: u64) -> VortexResult<bool> {
        if Self::has_opaque_window(&seg.plan) {
            return Ok(false);
        }
        if !self.respect_seek_granularity {
            return Ok(true);
        }
        if let Plan::RowSequence(seq @ RowSequence::OnDemand(_)) = seg.plan.as_ref()
            && seg.deleted.is_none()
        {
            // An earlier source can leave a partially filled bucket. Cutting
            // at a child boundary is always legal. Only inspect the descriptor
            // containing the cut when the bucket would divide a child.
            let Some(index) = seq.child_index_at_row(needed) else {
                vortex_bail!("no partition covers split boundary {needed}");
            };
            if seq.partition_span(index)?.rows().start == needed {
                return Ok(true);
            }
            let child = seq.materialize(index, None)?;
            return Ok(WindowedPlan::seek_granularity(&child) == SeekGranularity::Row);
        }
        Ok(WindowedPlan::seek_granularity(&seg.plan) == SeekGranularity::Row)
    }

    fn split_segment_at_live_rows(
        seg: PlanSegment,
        live_take: u64,
    ) -> VortexResult<(PlanSegment, PlanSegment)> {
        let total_phys = seg.plan.row_count();
        let cut = match &seg.deleted {
            None => live_take.min(total_phys),
            Some(del) => find_physical_cut_for_live_rows(total_phys, del, live_take),
        };

        let global = RowSpan::new(seg.global_range);
        let source = RowSpan::new(seg.source_range);
        let slice = |span: RowSpan| -> VortexResult<PlanSegment> {
            let deleted = seg
                .deleted
                .as_ref()
                .map(|rows| span.local_selection(rows))
                .filter(|rows| !rows.is_empty());
            Ok(PlanSegment {
                global_range: global.to_parent(span.rows()),
                source_range: source.to_parent(span.rows()),
                source_id: seg.source_id.clone(),
                plan: WindowedPlan::slice(&seg.plan, span.rows())?,
                pending_deletes: None,
                estimated_rows: span
                    .row_count()
                    .saturating_sub(deleted.as_ref().map_or(0, RowSet::len)),
                deleted,
            })
        };
        let left = slice(RowSpan::new(0..cut))?;
        let right = slice(RowSpan::new(cut..total_phys))?;
        Ok((left, right))
    }

    fn build_split_from_bucket(
        bucket: Vec<PlanSegment>,
        estimated_rows: u64,
    ) -> VortexResult<Split> {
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
                .map_or(vortex_array::dtype::DType::Null, |p| p.dtype().clone());
            Plan::try_from_partitions(dtype, children)?
        };

        Ok(Split {
            row_range: g_start..g_end,
            estimated_rows,
            plan,
        })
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
