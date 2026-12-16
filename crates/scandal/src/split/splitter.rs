//! Expand the metadata needed to balance [Split]s with the sans-I/O [Splitter].
//!
//! An optional `ScanRequest` enables file and zone pruning. Each split carries
//! a root row range, an estimate of live rows and a windowed plan.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_bail};

use crate::compile::EvidenceEvaluator;
use crate::format::ExpansionRequest;
use crate::io::{IoLimits, IoScheduler};
use crate::kernel::RowSet;
use crate::operator::scan::ScanRequest;
use crate::plan::{
    AggRequest, DeleteSource, NodeTask, PartitionSequence, Plan, PreloadedDeletes, RowRestriction,
    RowSpan, SeekGranularity, SelectedPartition,
};
use crate::scan::ScanOrder;
use crate::sync::{WaitQueue, Waiter};
use vortex_session::VortexSession;

use super::prune::{ZonePruner, lookup_rows};
use super::window::{ResolvedDeleteSource, WindowedDeleteSource, WindowedPlan};

/// A balanced, self-contained distributed partition of a `Plan` (`DESIGN.md` §1).
#[derive(Clone, Debug)]
pub struct Split {
    /// Global ordinal row range `[start..end)` covered by this split in the root `Plan`.
    pub root_row_range: Range<u64>,
    /// Estimated (or exact post-prune / post-delete) surviving rows in this split.
    pub estimated_live_rows: u64,
    /// Self-contained executable `Plan` scoped strictly to this split's assigned rows.
    pub plan: Arc<Plan>,
}

/// Explicit observable state of [`Splitter`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SplitterState {
    Pending,
    Expanding,
    Done,
}

/// Progress result returned by [`Splitter::step`].
#[derive(Debug)]
pub enum SplitterProgress {
    Blocked(Waiter),
    Done(Vec<Split>),
}

/// Controls how deeply [`Splitter`] expands `Plan::Lazy` hierarchies.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ExpansionDepth {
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

#[derive(Clone, Debug)]
struct PlanSegment {
    root_row_range: Range<u64>,
    source_row_range: Range<u64>,
    source_id: Option<Arc<str>>,
    plan: Arc<Plan>,
    pending_deletes: Option<Arc<dyn DeleteSource>>,
    deleted: Option<RowSet>,
    restriction: Option<RowRestriction>,
    estimated_live_rows: u64,
}

impl PlanSegment {
    fn has_restrictions(&self) -> bool {
        self.restriction.is_some() || self.deleted.is_some() || self.pending_deletes.is_some()
    }

    /// The original physical span is fixed when a segment is placed.
    fn physical_rows(&self) -> u64 {
        self.root_row_range.end - self.root_row_range.start
    }

    fn live_rows(&self) -> RowSet {
        let mut rows = RowSet::from_range(0..self.physical_rows());
        if let Some(restriction) = &self.restriction {
            rows = restriction.apply(&rows);
        }
        if let Some(deleted) = &self.deleted {
            rows = rows.difference(deleted);
        }
        rows
    }

    fn restrict(&mut self, restriction: RowRestriction) {
        self.restriction = Some(match self.restriction.take() {
            None => restriction,
            Some(existing) => {
                let domain = RowSet::from_range(0..self.physical_rows());
                RowRestriction::Include(restriction.apply(&existing.apply(&domain)))
            }
        });
        self.estimated_live_rows = self.live_rows().len();
    }

    /// Each mask moves to the child's origin independently. Taking a complement
    /// of the combined live rows would turn request pruning into stored deletes.
    fn child(&self, span: RowSpan, plan: Arc<Plan>) -> Self {
        let pending_deletes = self.pending_deletes.as_ref().map(|source| {
            Arc::new(WindowedDeleteSource::new(
                Arc::clone(source),
                span.parent_row_range(),
            )) as Arc<dyn DeleteSource>
        });
        let mut child = Self {
            root_row_range: RowSpan::new(self.root_row_range.clone())
                .range_to_parent(span.parent_row_range()),
            source_row_range: RowSpan::new(self.source_row_range.clone())
                .range_to_parent(span.parent_row_range()),
            source_id: self.source_id.clone(),
            plan,
            pending_deletes,
            deleted: self
                .deleted
                .as_ref()
                .map(|d| span.selection_to_local(d))
                .filter(|d| !d.is_empty()),
            restriction: self.restriction.as_ref().map(|r| r.local(span)),
            estimated_live_rows: span.row_count(),
        };
        child.estimated_live_rows = child.live_rows().len();
        child
    }
}

#[derive(Debug)]
enum FrontierSlot {
    Unresolved(PlanSegment),
    ExpandingLazy {
        seg: PlanSegment,
        task: NodeTask<Arc<Plan>>,
    },
    LookingUpRows {
        seg: PlanSegment,
        task: NodeTask<Option<RowSet>>,
    },
    PruningZones {
        seg: PlanSegment,
        data: Arc<Plan>,
        driver: Box<ZonePruner>,
    },
    FetchingDeletes {
        seg: PlanSegment,
        data: Arc<Plan>,
        task: NodeTask<RowSet>,
    },
    Ready(PlanSegment),
}

enum SplitterPhase {
    Pending {
        root_plan: Arc<Plan>,
        request: Box<ScanRequest>,
        session: VortexSession,
    },
    Expanding {
        request: Arc<ExpansionRequest>,
        candidates: Vec<FrontierSlot>,
        source_count: Option<usize>,
    },
    Done,
}

impl std::fmt::Debug for SplitterPhase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Pending { .. } => f.write_str("Pending"),
            Self::Expanding { candidates, .. } => f
                .debug_struct("Expanding")
                .field("candidates", &candidates.len())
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
    child_sources: Vec<Arc<str>>,
    expansion_depth: ExpansionDepth,
    respect_seek_granularity: bool,
    wake_queue: Arc<WaitQueue>,
    stats: SplitterStats,
    phase: SplitterPhase,
}

/// Configures a split before the first metadata request can be issued.
#[derive(Debug)]
pub struct SplitterBuilder {
    plan: Arc<Plan>,
    target_splits: usize,
    scheduler: Arc<IoScheduler>,
    request: Option<ScanRequest>,
    session: VortexSession,
    child_sources: Vec<Arc<str>>,
    expansion_depth: ExpansionDepth,
    respect_seek_granularity: bool,
}

impl SplitterBuilder {
    /// Creates a new `Splitter` targeting `target_splits` balanced partitions.
    #[must_use]
    pub fn new(plan: Arc<Plan>, target_splits: usize) -> Self {
        Self {
            target_splits: target_splits.max(1),
            scheduler: Arc::new(IoScheduler::new(IoLimits::default(), None)),
            request: None,
            session: EvidenceEvaluator::default_session().clone(),
            child_sources: Vec::new(),
            expansion_depth: ExpansionDepth::ToConcretePlans,
            respect_seek_granularity: true,
            plan,
        }
    }

    /// Binds an external [`IoScheduler`] for sans-IO `Lazy` / `Zoned` / `Deleted` metadata reads.
    #[must_use]
    pub fn with_scheduler(mut self, scheduler: Arc<IoScheduler>) -> Self {
        self.scheduler = scheduler;
        self
    }

    /// Bind the request used for physical expansion and pruning. One snapshot
    /// governs the entire split, including children opened after an I/O wait.
    #[must_use]
    pub fn with_request(mut self, request: ScanRequest) -> Self {
        self.request = Some(request);
        self
    }

    /// Use the same host session for expansion and split evidence.
    #[must_use]
    pub fn with_session(mut self, session: VortexSession) -> Self {
        self.session = session;
        self
    }

    /// Associates explicit `source_id`s with the top-level children of `plan` (useful for
    /// manifest-only `ExpansionDepth::MinimalHierarchy` or tiny fully-preloaded test files).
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
    pub const fn with_expansion_depth(mut self, depth: ExpansionDepth) -> Self {
        self.expansion_depth = depth;
        self
    }

    /// Configures whether `SeekGranularity::RowGroup` leaves remain indivisible at RowGroup boundaries.
    #[must_use]
    pub const fn with_respect_seek_granularity(mut self, respect: bool) -> Self {
        self.respect_seek_granularity = respect;
        self
    }

    /// Freeze configuration. Snapshot dynamic predicates on the first step.
    pub fn start(self) -> Splitter {
        let request = self.request.unwrap_or_else(|| {
            ScanRequest::new(None, crate::plan::Emit::project_all(self.plan.dtype()))
        });
        Splitter {
            target_splits: self.target_splits,
            scheduler: self.scheduler,
            child_sources: self.child_sources,
            expansion_depth: self.expansion_depth,
            respect_seek_granularity: self.respect_seek_granularity,
            wake_queue: Arc::new(WaitQueue::new()),
            stats: SplitterStats::default(),
            phase: SplitterPhase::Pending {
                root_plan: self.plan,
                request: Box::new(request),
                session: self.session,
            },
        }
    }
}

impl Splitter {
    /// Configure partitioning of a physical plan.
    pub fn builder(plan: Arc<Plan>, target_splits: usize) -> SplitterBuilder {
        SplitterBuilder::new(plan, target_splits)
    }

    /// Returns the current [`SplitterState`].
    #[must_use]
    pub const fn state(&self) -> SplitterState {
        match self.phase {
            SplitterPhase::Pending { .. } => SplitterState::Pending,
            SplitterPhase::Expanding { .. } => SplitterState::Expanding,
            SplitterPhase::Done => SplitterState::Done,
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
    pub fn step(&mut self) -> VortexResult<SplitterProgress> {
        let result = self.try_step();
        if result.is_err() {
            self.phase = SplitterPhase::Done;
        }
        result
    }

    fn require_extent(plan: &Plan) -> VortexResult<u64> {
        let Some(count) = plan.row_domain().exact_rows() else {
            vortex_bail!("splitting requires exact physical row counts; expand lazy files first");
        };
        Ok(count)
    }

    fn try_step(&mut self) -> VortexResult<SplitterProgress> {
        if matches!(self.phase, SplitterPhase::Pending { .. })
            && let SplitterPhase::Pending {
                root_plan,
                request,
                session,
            } = std::mem::replace(&mut self.phase, SplitterPhase::Done)
        {
            let mut request = *request;
            request.requirements.row_address = true;
            let binding = request.validate_root(&root_plan, ScanOrder::Unordered)?;
            let Some(total) = binding.domain.exact_rows() else {
                vortex_bail!("splitting requires exact physical row counts");
            };
            if total == 0 {
                return Ok(SplitterProgress::Done(Vec::new()));
            }
            // Transfer file-relative deletes exactly once into the split's
            // physical domain. Descending into a child cannot reapply them.
            let plan = if let Some(deletes) = request.deletes.take() {
                Arc::new(Plan::Deleted {
                    data: root_plan,
                    deletes,
                })
            } else {
                root_plan
            };
            let mut request = request.for_expansion(&session);
            request.bound_merge_strategies = binding.merge_strategies;
            let request = Arc::new(request);
            let (candidates, source_count) = self.seed_candidates(&plan, total, &request)?;
            self.phase = SplitterPhase::Expanding {
                request,
                candidates,
                source_count,
            };
        }

        loop {
            let SplitterPhase::Expanding {
                ref request,
                ref mut candidates,
                source_count,
            } = self.phase
            else {
                return Ok(SplitterProgress::Done(Vec::new()));
            };

            let waiter = self.wake_queue.waiter();
            let waker = Waker::from(Arc::clone(&self.wake_queue));
            let mut cx = Context::from_waker(&waker);

            // 1. Synchronous structural expansion & task launch pass.
            Self::classify_candidates(
                candidates,
                self.target_splits,
                self.expansion_depth,
                request,
                &self.scheduler,
                &mut self.stats,
            )?;

            // 2. Poll all active async tasks concurrently in a single I/O wave.
            let mut any_pending = false;
            let mut next_candidates = Vec::with_capacity(candidates.len());

            for candidate in std::mem::take(candidates) {
                match candidate {
                    FrontierSlot::ExpandingLazy { seg, mut task } => match task.poll(&mut cx) {
                        Poll::Ready(Ok(expanded)) => {
                            if let Some(new_seg) = Self::finish_lazy_segment(
                                seg,
                                expanded,
                                &self.scheduler,
                                &mut self.stats,
                            )? {
                                next_candidates.push(FrontierSlot::Unresolved(new_seg));
                            }
                        }
                        Poll::Ready(Err(e)) => return Err(e),
                        Poll::Pending => {
                            any_pending = true;
                            next_candidates.push(FrontierSlot::ExpandingLazy { seg, task });
                        }
                    },
                    FrontierSlot::LookingUpRows { mut seg, mut task } => match task.poll(&mut cx) {
                        Poll::Ready(result) => {
                            if let Some(rows) = result? {
                                let before = seg.estimated_live_rows;
                                seg.restrict(RowRestriction::Include(rows));
                                self.stats.pruned_rows = self
                                    .stats
                                    .pruned_rows
                                    .saturating_add(before.saturating_sub(seg.estimated_live_rows));
                            }
                            if seg.estimated_live_rows == 0 {
                                self.stats.segments_pruned += 1;
                            } else {
                                next_candidates.push(FrontierSlot::Unresolved(seg));
                            }
                        }
                        Poll::Pending => {
                            any_pending = true;
                            next_candidates.push(FrontierSlot::LookingUpRows { seg, task });
                        }
                    },
                    FrontierSlot::PruningZones {
                        seg,
                        data,
                        mut driver,
                    } => match driver.poll(&mut cx, &self.scheduler) {
                        Poll::Ready(Ok(runs_opt)) => {
                            Self::finish_zoned_segment(
                                seg,
                                data,
                                runs_opt,
                                &mut next_candidates,
                                &mut self.stats,
                            )?;
                        }
                        Poll::Ready(Err(e)) => return Err(e),
                        Poll::Pending => {
                            any_pending = true;
                            next_candidates.push(FrontierSlot::PruningZones { seg, data, driver });
                        }
                    },
                    FrontierSlot::FetchingDeletes {
                        seg,
                        data,
                        mut task,
                    } => match task.poll(&mut cx) {
                        Poll::Ready(Ok(deleted)) => {
                            if let Some(ready_seg) =
                                Self::finish_deleted_segment(seg, data, deleted, &mut self.stats)
                            {
                                next_candidates.push(FrontierSlot::Unresolved(ready_seg));
                            }
                        }
                        Poll::Ready(Err(e)) => return Err(e),
                        Poll::Pending => {
                            any_pending = true;
                            next_candidates.push(FrontierSlot::FetchingDeletes { seg, data, task });
                        }
                    },
                    other => next_candidates.push(other),
                }
            }
            *candidates = next_candidates;

            if candidates
                .iter()
                .any(|s| matches!(s, FrontierSlot::Unresolved(_)))
            {
                continue;
            }

            // Even a synchronous self-wake needs a turn of the host driver.
            // Return the pre-poll epoch so no callback can be missed.
            if any_pending {
                return Ok(SplitterProgress::Blocked(waiter));
            }

            // All candidates are `FrontierSlot::Ready` — extract segments and partition into balanced `Split`s!
            let ready_segments: Vec<PlanSegment> = std::mem::take(candidates)
                .into_iter()
                .filter_map(|s| match s {
                    FrontierSlot::Ready(seg) if seg.estimated_live_rows > 0 => Some(seg),
                    _ => None,
                })
                .collect();
            if let Some(count) = source_count {
                // A source may lose all its zones in separate I/O waves. Count
                // it once, using its physical origin even if paths repeat.
                let origin = |s: &PlanSegment| s.root_row_range.start - s.source_row_range.start;
                let surviving = ready_segments
                    .chunk_by(|a, b| origin(a) == origin(b))
                    .count();
                self.stats.segments_pruned = count - surviving;
            }
            let splits = self.partition_segments(ready_segments, request)?;
            self.phase = SplitterPhase::Done;
            return Ok(SplitterProgress::Done(splits));
        }
    }

    fn seed_candidates(
        &self,
        root_plan: &Arc<Plan>,
        total: u64,
        request: &ExpansionRequest,
    ) -> VortexResult<(Vec<FrontierSlot>, Option<usize>)> {
        if let Plan::Concat(seq) = root_plan.execution_data().as_ref()
            && !self.child_sources.is_empty()
            && self.child_sources.len() == seq.partition_count()
        {
            let mut out = Vec::with_capacity(seq.partition_count());
            let demand = request.demand_for(root_plan.dtype());
            for part in seq.selected(&RowSet::from_range(0..total)) {
                let part = part?;
                let child = part.partition_plan(Some(&demand))?;
                if child.is_proven_empty() {
                    continue;
                }
                let len = part.parent_row_span.row_count();
                out.push(FrontierSlot::Unresolved(PlanSegment {
                    root_row_range: part.parent_row_span.parent_row_range(),
                    source_row_range: 0..len,
                    source_id: Some(Arc::clone(&self.child_sources[part.index])),
                    plan: child,
                    pending_deletes: None,
                    deleted: None,
                    restriction: None,
                    estimated_live_rows: len,
                }));
            }
            return Ok((out, Some(seq.partition_count())));
        }

        let root_src = self.lookup_plan_source(root_plan);
        Ok((
            vec![FrontierSlot::Unresolved(PlanSegment {
                root_row_range: 0..total,
                source_row_range: 0..total,
                source_id: root_src,
                plan: Arc::clone(root_plan),
                pending_deletes: None,
                deleted: None,
                restriction: None,
                estimated_live_rows: total,
            })],
            None,
        ))
    }

    fn lookup_plan_source(&self, plan: &Plan) -> Option<Arc<str>> {
        let obj_id = WindowedPlan::discover_single_object(plan)?;
        let spec = self.scheduler.registration(obj_id)?;
        Some(spec.identity.location)
    }

    fn classify_candidates(
        candidates: &mut Vec<FrontierSlot>,
        target_splits: usize,
        expansion_depth: ExpansionDepth,
        request: &Arc<ExpansionRequest>,
        scheduler: &Arc<IoScheduler>,
        stats: &mut SplitterStats,
    ) -> VortexResult<()> {
        let has_filters = !request.open_conjuncts().is_empty();
        // Loop synchronously to flatten row sequences and peel `Deleted` / `Zoned` wrappers
        // until every candidate is either an active async task or `Ready`.
        loop {
            let total_est: u64 = candidates.iter().map(Self::candidate_estimated_rows).sum();
            let k_u64 = (target_splits as u64).max(1);
            let ideal_split_rows = total_est.div_ceil(k_u64).max(1);
            let can_stop_lazy = expansion_depth == ExpansionDepth::MinimalHierarchy
                && !has_filters
                && candidates.len() >= target_splits
                && candidates
                    .iter()
                    .all(|s| Self::candidate_estimated_rows(s) <= ideal_split_rows);

            let mut changed = false;
            let mut next = Vec::with_capacity(candidates.len());

            let mut pending = std::mem::take(candidates).into_iter();
            while let Some(candidate) = pending.next() {
                let current_count = next.len() + 1 + pending.len();
                let FrontierSlot::Unresolved(mut seg) = candidate else {
                    next.push(candidate);
                    continue;
                };

                if seg.estimated_live_rows == 0 || seg.physical_rows() == 0 {
                    changed = true;
                    continue;
                }

                if seg.source_id.is_none()
                    && let Some(obj_id) = WindowedPlan::discover_single_object(&seg.plan)
                    && let Some(spec) = scheduler.registration(obj_id)
                {
                    seg.source_id = Some(spec.identity.location);
                    seg.source_row_range = 0..seg.physical_rows();
                }

                let plan_ref = Arc::clone(&seg.plan);
                if has_filters
                    && matches!(plan_ref.as_ref(), Plan::Zoned { .. } | Plan::Indexed { .. })
                {
                    // Collect lookups before zone runs can slice away their mapping.
                    let (indexes, data) = plan_ref.detach_indexes();
                    if !indexes.is_empty() {
                        changed = true;
                        seg.plan = data;
                        let task = lookup_rows(
                            indexes,
                            Arc::clone(request),
                            seg.physical_rows(),
                            scheduler,
                        );
                        next.push(FrontierSlot::LookingUpRows { seg, task });
                        continue;
                    }
                }
                match plan_ref.as_ref() {
                    Plan::Empty { .. } => {
                        changed = true;
                        stats.segments_pruned += 1;
                        continue;
                    }
                    Plan::Indexed { data, .. } => {
                        changed = true;
                        seg.plan = Arc::clone(data);
                        next.push(FrontierSlot::Unresolved(seg));
                    }
                    Plan::Lazy(lazy) => {
                        if lazy
                            .exact_summary(&AggRequest::row_count())
                            .and_then(|s| s.as_primitive_opt()?.as_::<u64>())
                            == Some(0)
                        {
                            changed = true;
                            stats.segments_pruned += 1;
                            stats.pruned_rows =
                                stats.pruned_rows.saturating_add(seg.estimated_live_rows);
                            continue;
                        }
                        let bound = if seg.has_restrictions() {
                            Arc::new(request.for_window(lazy.dtype()))
                        } else {
                            Arc::clone(request)
                        };
                        if lazy.prune(&bound.demand_for(lazy.dtype()))
                            == crate::plan::PruneDecision::CannotMatch
                        {
                            changed = true;
                            stats.segments_pruned += 1;
                            stats.pruned_rows =
                                stats.pruned_rows.saturating_add(seg.estimated_live_rows);
                            continue;
                        }
                        if can_stop_lazy && seg.pending_deletes.is_none() {
                            next.push(FrontierSlot::Ready(seg));
                        } else {
                            changed = true;
                            stats.lazy_expansions += 1;
                            let task = NodeTask::new(
                                Arc::clone(lazy),
                                bound,
                                scheduler,
                                |node, q, node_io| Box::pin(q.expand_checked(node, node_io)),
                            );
                            next.push(FrontierSlot::ExpandingLazy { seg, task });
                        }
                    }
                    Plan::Selected { data, restriction } => {
                        changed = true;
                        restriction.validate(data)?;
                        let before = seg.estimated_live_rows;
                        seg.plan = Arc::clone(data);
                        seg.restrict(restriction.clone());
                        stats.pruned_rows = stats
                            .pruned_rows
                            .saturating_add(before.saturating_sub(seg.estimated_live_rows));
                        if seg.estimated_live_rows == 0 {
                            stats.segments_pruned += 1;
                        } else {
                            next.push(FrontierSlot::Unresolved(seg));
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
                                    RowSet::from_range(0..seg.physical_rows()).difference(keep);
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
                                // Push `DeleteSource` inward past `Lazy`/`Zoned`/`PartitionSequence` so data
                                // min/max pruning runs BEFORE any delete-file I/O (`DESIGN.md` §0.8 / `R7`)!
                                seg.plan = Arc::clone(data);
                                seg.pending_deletes = Some(Arc::clone(deletes));
                                next.push(FrontierSlot::Unresolved(seg));
                            }
                        }
                    }
                    Plan::Zoned {
                        data,
                        zones: evidence,
                    } => {
                        let Some(evidence) = evidence.partition(data) else {
                            changed = true;
                            seg.plan = Arc::clone(data);
                            next.push(FrontierSlot::Unresolved(seg));
                            continue;
                        };
                        if has_filters
                            && let Some(driver) = ZonePruner::start(
                                Arc::clone(evidence),
                                data,
                                Arc::clone(request),
                                scheduler,
                            )
                        {
                            changed = true;
                            stats.zones_evaluated += driver.num_zones();
                            next.push(FrontierSlot::PruningZones {
                                seg,
                                data: Arc::clone(data),
                                driver: Box::new(driver),
                            });
                        } else if request.program().is_scalar_aggregate()
                            && seg.estimated_live_rows <= ideal_split_rows
                            && !Self::contains_unresolved_inner(data, false, !can_stop_lazy)
                        {
                            // Preserve outer `Plan::Zoned` for 0-I/O aggregate pushdown when whole!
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
                            seg.estimated_live_rows,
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
                    Plan::Concat(seq) => {
                        if let PartitionSequence::OnDemand(source) = seq
                            && (expansion_depth == ExpansionDepth::MinimalHierarchy
                                || source.is_chunk_sequence())
                            && !has_filters
                            && !seg.has_restrictions()
                            && seq.partition_count() > target_splits
                        {
                            // Cut a large virtual sequence at physical child boundaries. The
                            // resulting windows still resolve their descriptors on demand.
                            let runs =
                                usize::try_from(seg.estimated_live_rows.div_ceil(ideal_split_rows))
                                    .unwrap_or(target_splits);
                            let global = RowSpan::new(seg.root_row_range);
                            let source = RowSpan::new(seg.source_row_range);
                            for (plan, rows) in seg.plan.split_runs(runs, None)? {
                                if rows.is_empty() {
                                    continue;
                                }
                                next.push(FrontierSlot::Ready(PlanSegment {
                                    root_row_range: global.range_to_parent(rows.clone()),
                                    source_row_range: source.range_to_parent(rows.clone()),
                                    estimated_live_rows: rows.end - rows.start,
                                    source_id: seg.source_id.clone(),
                                    plan,
                                    pending_deletes: None,
                                    deleted: None,
                                    restriction: None,
                                }));
                            }
                        } else if seg.pending_deletes.is_none()
                            && (seg.has_restrictions()
                                && matches!(seq, PartitionSequence::OnDemand(_))
                                || Self::should_descend_sequence(
                                    &seg.plan,
                                    current_count,
                                    target_splits,
                                    seg.estimated_live_rows,
                                    ideal_split_rows,
                                    has_filters,
                                    !can_stop_lazy,
                                ))
                        {
                            changed = true;
                            let live = seg.live_rows();
                            let demand = if seg.has_restrictions() {
                                request
                                    .for_window(seg.plan.dtype())
                                    .demand_for(seg.plan.dtype())
                            } else {
                                request.demand_for(seg.plan.dtype())
                            };
                            for part in seq.selected(&live) {
                                let part = part?;
                                let child = part.partition_plan(Some(&demand))?;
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
                    Plan::Struct { .. } if has_filters => {
                        let mut ctx = ExecutionCtx::new(request.session().clone());
                        let mut fields = plan_ref.field_proofs();
                        for conjunct in request.open_conjuncts() {
                            let Some(proof) = &conjunct.falsify_proof else {
                                continue;
                            };
                            let Some(result) = fields.evaluate(proof, &mut ctx)? else {
                                continue;
                            };
                            stats.zones_evaluated += result.bounds.len();
                            if result.mask.all_false() {
                                continue;
                            }
                            let before = seg.estimated_live_rows;
                            // Keep stored visibility independent of the request.
                            seg.restrict(RowRestriction::Exclude(result.rows()));
                            stats.pruned_rows = stats
                                .pruned_rows
                                .saturating_add(before - seg.estimated_live_rows);
                            if seg.estimated_live_rows == 0 {
                                break;
                            }
                        }
                        if seg.estimated_live_rows == 0 {
                            stats.segments_pruned += 1;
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
                    | Plan::AsyncLeaf(_) => {
                        Self::finalize_or_fetch_deletes(seg, scheduler, &mut next, &mut changed);
                    }
                }
            }

            *candidates = next;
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
        let surviving = seg.live_rows();
        let task = NodeTask::new(del_src, surviving, scheduler, |ds, surv, node_io| {
            ds.fetch_deleted(surv, node_io)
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
        if let Plan::Zoned { data, zones } = plan
            && zones.partition(data).is_none()
        {
            return Self::should_descend_sequence(
                data,
                current_count,
                target_splits,
                seg_rows,
                ideal_split_rows,
                has_filters,
                expand_lazy,
            );
        }
        let Plan::Concat(seq) = plan else {
            return false;
        };
        // Look through stored singletons without opening deferred descriptors.
        if let PartitionSequence::Stored(children) = seq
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
        seq.partition_count() > 0 && (current_count < target_splits || seg_rows > ideal_split_rows)
    }

    fn contains_unresolved_inner(plan: &Plan, has_filters: bool, expand_lazy: bool) -> bool {
        match plan {
            Plan::Zoned { data, zones } if zones.partition(data).is_none() => {
                Self::contains_unresolved_inner(data, has_filters, expand_lazy)
            }
            Plan::Lazy(_) => expand_lazy,
            Plan::Selected { .. } | Plan::Deleted { .. } => true,
            Plan::Zoned { data, .. } | Plan::Indexed { data, .. } => {
                has_filters || Self::contains_unresolved_inner(data, has_filters, expand_lazy)
            }
            Plan::Concat(PartitionSequence::Stored(children)) => children
                .iter()
                .any(|c| Self::contains_unresolved_inner(c, has_filters, expand_lazy)),
            Plan::Concat(PartitionSequence::OnDemand(source)) => {
                has_filters || (expand_lazy && !source.is_chunk_sequence())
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
        let mut segment = parent.child(part.parent_row_span, child);
        if parent.source_id.is_none() {
            segment.source_row_range = 0..part.parent_row_span.row_count();
        }
        out.push(FrontierSlot::Unresolved(segment));
    }

    fn finish_lazy_segment(
        mut seg: PlanSegment,
        expanded: Arc<Plan>,
        scheduler: &Arc<IoScheduler>,
        stats: &mut SplitterStats,
    ) -> VortexResult<Option<PlanSegment>> {
        let orig_rows = seg.physical_rows();
        let new_rows = Self::require_extent(&expanded)?;
        if new_rows == 0 {
            stats.segments_pruned += 1;
            stats.pruned_rows = stats.pruned_rows.saturating_add(seg.estimated_live_rows);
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
        seg.estimated_live_rows = seg.live_rows().len();
        Ok(Some(seg))
    }

    fn finish_zoned_segment(
        mut seg: PlanSegment,
        data: Arc<Plan>,
        runs_opt: Option<Vec<Range<u64>>>,
        next_candidates: &mut Vec<FrontierSlot>,
        stats: &mut SplitterStats,
    ) -> VortexResult<()> {
        let Some(runs) = runs_opt else {
            seg.plan = data;
            next_candidates.push(FrontierSlot::Unresolved(seg));
            return Ok(());
        };
        let before = seg.estimated_live_rows;
        let mut after = 0;
        // A lazy or opaque node retains its original coordinate system.
        if Self::has_opaque_window(&data) {
            seg.plan = data;
            seg.restrict(RowRestriction::Include(RowSet::from_ranges(runs)));
            after = seg.estimated_live_rows;
            if after > 0 {
                next_candidates.push(FrontierSlot::Unresolved(seg));
            }
        } else {
            for range in runs {
                let child = seg.child(
                    RowSpan::new(range.clone()),
                    WindowedPlan::slice(&data, range)?,
                );
                if child.estimated_live_rows > 0 {
                    after += child.estimated_live_rows;
                    next_candidates.push(FrontierSlot::Unresolved(child));
                }
            }
        }
        stats.pruned_rows = stats
            .pruned_rows
            .saturating_add(before.saturating_sub(after));
        if after == 0 {
            stats.segments_pruned += 1;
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
        let total = seg.physical_rows();
        let valid_domain = RowSet::from_range(0..total);
        let before = seg.estimated_live_rows;
        let merged_del = match seg.deleted.take() {
            Some(prev) => prev.union(&mask.intersect(&valid_domain)),
            None => mask.intersect(&valid_domain),
        };
        seg.plan = data;
        seg.deleted = (!merged_del.is_empty()).then_some(merged_del);
        seg.estimated_live_rows = seg.live_rows().len();
        stats.deleted_rows = stats
            .deleted_rows
            .saturating_add(before.saturating_sub(seg.estimated_live_rows));
        if seg.estimated_live_rows == 0 {
            stats.segments_pruned += 1;
            return None;
        }
        Some(seg)
    }

    fn candidate_estimated_rows(candidate: &FrontierSlot) -> u64 {
        match candidate {
            FrontierSlot::Unresolved(s)
            | FrontierSlot::ExpandingLazy { seg: s, .. }
            | FrontierSlot::LookingUpRows { seg: s, .. }
            | FrontierSlot::PruningZones { seg: s, .. }
            | FrontierSlot::FetchingDeletes { seg: s, .. }
            | FrontierSlot::Ready(s) => s.estimated_live_rows,
        }
    }

    fn partition_segments(
        &self,
        segments: Vec<PlanSegment>,
        request: &ExpansionRequest,
    ) -> VortexResult<Vec<Split>> {
        let mut remaining_rows: u64 = segments.iter().map(|s| s.estimated_live_rows).sum();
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
                if splits_left == 1 || bucket_rows + seg.estimated_live_rows <= want {
                    bucket_rows += seg.estimated_live_rows;
                    bucket.push(seg);
                    if splits_left > 1 && bucket_rows >= want {
                        break;
                    }
                    continue;
                }

                let needed = want - bucket_rows;
                if needed > 0 && self.can_sub_slice(&seg, needed)? {
                    let (left, right) = self.split_segment_at_live_rows(seg, needed, request)?;
                    bucket_rows += left.estimated_live_rows;
                    bucket.push(left);
                    if right.estimated_live_rows > 0 {
                        queue.push_front(right);
                    }
                    break;
                }

                // Indivisible segment (`SeekGranularity::RowGroup` or unexpanded `Lazy`):
                if bucket.is_empty() {
                    bucket_rows += seg.estimated_live_rows;
                    bucket.push(seg);
                    break;
                }
                let overshoot = (bucket_rows + seg.estimated_live_rows) - want;
                let undershoot = want - bucket_rows;
                let enough_left_after = (queue.len() as u64) >= (splits_left - 1);
                if overshoot <= undershoot && enough_left_after {
                    bucket_rows += seg.estimated_live_rows;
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

        // The final bucket drains every remaining segment, including indivisible inputs.
        debug_assert!(queue.is_empty());
        Ok(splits)
    }

    fn has_opaque_window(plan: &Plan) -> bool {
        match plan {
            Plan::Lazy(_) | Plan::AsyncLeaf(_) => true,
            Plan::Selected { data, .. }
            | Plan::Deleted { data, .. }
            | Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. } => Self::has_opaque_window(data),
            Plan::Dict { codes, .. } => Self::has_opaque_window(codes),
            Plan::Concat(PartitionSequence::Stored(children)) => {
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
            | Plan::Concat(PartitionSequence::OnDemand(_)) => false,
        }
    }

    fn can_sub_slice(&self, seg: &PlanSegment, needed: u64) -> VortexResult<bool> {
        if Self::has_opaque_window(&seg.plan) {
            return Ok(false);
        }
        if !self.respect_seek_granularity {
            return Ok(true);
        }
        if let Plan::Concat(seq @ PartitionSequence::OnDemand(_)) = seg.plan.as_ref()
            && !seg.has_restrictions()
        {
            // An earlier source can leave a partially filled bucket. Cutting
            // at a child boundary is always legal. Only inspect the descriptor
            // containing the cut when the bucket would divide a child.
            let Some(index) = seq.partition_index_at_row(needed) else {
                vortex_bail!("no partition covers split boundary {needed}");
            };
            if seq.partition_span(index)?.parent_row_range().start == needed {
                return Ok(true);
            }
            let child = seq.partition_plan(index, None)?;
            return Ok(WindowedPlan::seek_granularity(&child) == SeekGranularity::Row);
        }
        Ok(WindowedPlan::seek_granularity(&seg.plan) == SeekGranularity::Row)
    }

    fn split_segment_at_live_rows(
        &self,
        seg: PlanSegment,
        live_take: u64,
        request: &ExpansionRequest,
    ) -> VortexResult<(PlanSegment, PlanSegment)> {
        let total_phys = seg.physical_rows();
        let live_set = seg.live_rows();
        let raw_cut = find_physical_cut_for_live_rows(total_phys, &live_set, live_take);
        let masks = request
            .program()
            .masks()
            .output_cols
            .to_field_masks(seg.plan.dtype());
        let max_drift = raw_cut.min(total_phys.saturating_sub(raw_cut)) / 2;
        let cut = if let Some(advice) = WindowedPlan::split_advice(&seg.plan, &masks)
            && let Some(snapped) = advice.snap_cut(raw_cut, 0..total_phys, max_drift)
            && !live_set.intersect_range(0..snapped).is_empty()
            && !live_set.intersect_range(snapped..total_phys).is_empty()
        {
            snapped
        } else {
            raw_cut
        };
        let slice = |span: RowSpan| -> VortexResult<PlanSegment> {
            Ok(seg.child(
                span,
                WindowedPlan::slice(&seg.plan, span.parent_row_range())?,
            ))
        };
        let left = slice(RowSpan::new(0..cut))?;
        let right = slice(RowSpan::new(cut..total_phys))?;
        Ok((left, right))
    }

    fn build_split_from_bucket(
        bucket: Vec<PlanSegment>,
        estimated_live_rows: u64,
    ) -> VortexResult<Split> {
        let g_start = bucket.first().map_or(0, |s| s.root_row_range.start);
        let g_end = bucket.last().map_or(g_start, |s| s.root_row_range.end);

        let mut children: Vec<Arc<Plan>> = Vec::with_capacity(bucket.len());

        let mut next = g_start;
        for seg in bucket {
            if seg.root_row_range.start < next {
                vortex_bail!("overlapping physical split segments")
            }
            if seg.root_row_range.start > next {
                children.push(super::window::skipped_interval(
                    seg.plan.dtype(),
                    seg.root_row_range.start - next,
                ));
            }
            next = seg.root_row_range.end;
            let node_plan = match seg.deleted {
                Some(del) if !del.is_empty() => Arc::new(Plan::Deleted {
                    data: seg.plan,
                    deletes: Arc::new(ResolvedDeleteSource::new(del)),
                }),
                _ => seg.plan,
            };
            children.push(match seg.restriction {
                Some(restriction) => Arc::new(Plan::Selected {
                    data: node_plan,
                    restriction,
                }),
                None => node_plan,
            });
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

        if plan.row_domain().exact_rows() != Some(g_end - g_start) {
            vortex_bail!("split data does not cover its physical range")
        }
        Ok(Split {
            root_row_range: g_start..g_end,
            estimated_live_rows,
            plan,
        })
    }
}

fn find_physical_cut_for_live_rows(total_phys: u64, live_set: &RowSet, live_take: u64) -> u64 {
    if live_take == 0 {
        return 0;
    }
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
