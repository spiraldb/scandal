//! Ready regions, discovery holds and bisectable partition runs.

mod admission;
mod discovery;
mod fold;
pub(crate) use discovery::DiscoveryClaim;
pub(super) use fold::FoldTurn;
mod placement;
pub(crate) use placement::Placement;
mod prefix;
mod run;
mod visits;
pub(crate) use admission::{LazyScoutPermit, RegionContext, SourcePosition};
pub(in crate::scan) use prefix::PrefixWork;
pub use run::PartitionRun;

use std::borrow::Cow;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use arc_swap::ArcSwapOption;
use parking_lot::Mutex;
use smallvec::SmallVec;
use vortex_mask::Mask;

use super::driver::{PriorityOrder, Rank};
use super::planner::regions::RegionStep;
use crate::plan::{
    ConjunctSatisfaction, EvidenceSource, Plan, RowSet, SeekGranularity, ZoneBounds,
};
use crate::sync::{WaitQueue, Waiter};

/// Inline-allocated per-conjunct satisfaction vector (`0` heap allocs for `<= 8` conjuncts on `None`/`All`).
pub type SatisfactionVec = SmallVec<[ConjunctSatisfaction; 8]>;

/// Each descendant tracks which generation it has applied to its own rows.
/// The physical partition and proof vector span all descendants, including
/// runs stolen by other workers. Both expire with the last descendant.
#[derive(Clone, Debug)]
pub(crate) struct RetainedEvidence {
    pub(super) zones: Arc<RetainedZones>,
    pub(super) evaluated_dyn_gens: SmallVec<[u64; 4]>,
}

#[derive(Debug)]
pub(super) struct RetainedZones {
    pub(super) source: Arc<dyn EvidenceSource>,
    pub(super) bounds: ZoneBounds,
    pub(super) base_row_offset: u64,
    pub(super) falsified: ArcSwapOption<(SmallVec<[u64; 4]>, Mask)>,
}

impl RetainedEvidence {
    pub(super) fn new(
        source: Arc<dyn EvidenceSource>,
        bounds: ZoneBounds,
        base_row_offset: u64,
        evaluated_dyn_gens: SmallVec<[u64; 4]>,
    ) -> Self {
        Self {
            zones: Arc::new(RetainedZones {
                source,
                bounds,
                base_row_offset,
                falsified: ArcSwapOption::empty(),
            }),
            evaluated_dyn_gens,
        }
    }
}

/// A terminal payload with physical live rows and inherited region facts.
#[derive(Clone, Debug)]
pub struct Lease {
    pub live_rows: RowSet,
    pub plan: Arc<Plan>,
    pub(crate) lease_evidence: RegionContext,
    pub(crate) has_opaque_deletes: bool,
}

impl Lease {
    /// Creates a new [`Lease`] with no retained outer evidence.
    #[inline]
    #[must_use]
    pub fn new(row_range: Range<u64>, live_rows: RowSet, plan: Arc<Plan>) -> Self {
        Self {
            live_rows,
            plan,
            lease_evidence: RegionContext {
                placement: Placement::Root {
                    span: crate::plan::RowSpan::new(row_range),
                    reverse: None,
                },
                ..Default::default()
            },
            has_opaque_deletes: false,
        }
    }

    /// Positions in delivery order. Live rows are always physical ordinals.
    #[must_use]
    pub fn row_range(&self) -> Range<u64> {
        self.lease_evidence.placement.delivery()
    }
}

/// A selected visit remains position-dependent even if every row survived.
/// Earlier folds, opaque masks and partial proofs still belong to its owner.
#[derive(Debug)]
pub(crate) struct Selection {
    pub rows: RowSet,
    pub opaque: bool,
}

#[derive(Debug)]
pub(crate) struct Visit {
    /// Provisional capacity for this open. Never inherited by children.
    pub opening: Option<LazyScoutPermit>,
    pub plan: Arc<Plan>,
    pub context: RegionContext,
    pub satisfaction: SatisfactionVec,
    pub selection: Option<Selection>,
    pub cache: Option<super::compute::PendingResultCacheMeta>,
}

impl Visit {
    pub(crate) fn whole(
        plan: Arc<Plan>,
        satisfaction: SatisfactionVec,
        context: RegionContext,
    ) -> Self {
        Self {
            plan,
            context,
            satisfaction,
            opening: None,
            selection: None,
            cache: None,
        }
    }

    fn needs_grant(&self) -> bool {
        !self.admitted() && self.plan.requires_file_grant()
    }

    fn admitted(&self) -> bool {
        self.opening.is_some() || self.context.resources.file.is_some()
    }

    /// A directory ends its own open. Only a self-contained operation
    /// transfers a new reservation to its descendants. Either may be
    /// nested inside an already admitted file.
    pub(super) fn opened(&mut self, directory: bool) {
        if let Some(grant) = self.opening.take()
            && !directory
        {
            debug_assert!(self.context.resources.file.is_none());
            self.context.resources.file = Some(grant);
        }
    }

    pub(crate) fn rows(&self) -> Cow<'_, RowSet> {
        match &self.selection {
            Some(selected) => Cow::Borrowed(&selected.rows),
            None => Cow::Owned(RowSet::from_range(0..self.plan.row_count())),
        }
    }

    /// A residual with earlier folds or partial proofs is addressable
    /// even if the row count did not change.
    pub(crate) fn restrict(&mut self, rows: RowSet) {
        if let Some(selection) = &mut self.selection {
            selection.rows = rows;
        } else if rows.len() != self.plan.row_count()
            || !self.context.aggregates.shared()
            || self
                .satisfaction
                .iter()
                .any(|s| matches!(s, ConjunctSatisfaction::Partial(_)))
        {
            self.selection = Some(Selection {
                rows,
                opaque: false,
            });
        }
    }

    pub(crate) fn into_lease(self) -> (Lease, SatisfactionVec) {
        debug_assert!(self.opening.is_none());
        let Selection { rows, opaque } = self.selection.unwrap_or_else(|| Selection {
            rows: RowSet::from_range(0..self.plan.row_count()),
            opaque: false,
        });
        (
            Lease {
                live_rows: rows,
                plan: self.plan,
                lease_evidence: self.context,
                has_opaque_deletes: opaque,
            },
            self.satisfaction,
        )
    }
}

/// The non-cloneable right to publish descendants follows pending work
/// through handoff. A returned slot must never keep its frontier alive.
#[derive(Debug)]
#[must_use]
pub(crate) struct DiscoveryHold(std::sync::Weak<Frontier>);

impl Drop for DiscoveryHold {
    fn drop(&mut self) {
        if let Some(frontier) = self.0.upgrade() {
            let last = {
                let mut state = frontier.state.lock();
                debug_assert_ne!(state.discovering, 0);
                state.discovering -= 1;
                state.discovering == 0
            };
            if last {
                frontier.notify_waiters();
            }
        }
    }
}

#[derive(Debug)]
pub(in crate::scan) struct ReadyVisit {
    needs_grant: bool,
    rank: Option<Rank>,
    pub(in crate::scan) work: Visit,
    step: RegionStep,
}

#[derive(Debug, Default)]
struct FrontierState {
    fold: fold::FoldOwner,
    prefix: prefix::PrefixQueue,
    discovery: discovery::Discovery,
    queue: VecDeque<ReadyVisit>,
    // Failed speculation owns no grant. Successful visits and existing
    // partition runs must be able to satisfy demand before a retry.
    retries: VecDeque<ReadyVisit>,
    runs: Vec<Arc<PartitionRun>>,
    discovering: usize,
    closed: bool,
    returned: Vec<super::worker::Handoff>,
    output: VecDeque<vortex_array::ArrayRef>,
    cancelled: bool,
}

impl FrontierState {
    fn is_exhausted(&self) -> bool {
        (self.closed || self.discovering == 0)
            && !self.fold.needs_driver()
            && self.output.is_empty()
            && self.returned.is_empty()
            && self.prefix.unclaimed == 0
            && self.discovery.unclaimed() == 0
            && self.queue.is_empty()
            && self.retries.is_empty()
            && self.runs.iter().all(|r| r.cursor.remaining() == 0)
    }
}

/// The output contract fixes run admission once, for root and descendants.
/// All ordered delivery draws from one shared head. No retiring worker
/// can strand a required cursor behind a later, backpressured tail.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Route {
    #[default]
    Independent,
    SequentialFold,
    Prefix,
}

/// Claims and publication share the same lock as exhaustion checks.
#[derive(Debug, Default)]
pub struct Frontier {
    route: Route,
    state: Mutex<FrontierState>,
    has_discovery: AtomicBool,
    waiters: WaitQueue,
    admission: Arc<admission::Admission>,
    has_returned: AtomicBool,
    has_output: AtomicBool,
}

impl Frontier {
    /// Creates an empty `Frontier`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub(super) fn for_output(
        output: &super::driver::OutputControl,
        sequential: bool,
        file_limit: usize,
    ) -> Self {
        let route = if output.order_buffer().is_some() {
            Route::Prefix
        } else if sequential {
            Route::SequentialFold
        } else {
            Route::Independent
        };
        let frontier = Self {
            route,
            ..Self::default()
        };
        frontier.set_lazy_scout_limit(file_limit);
        frontier
    }

    pub(crate) fn uses_prefix(&self) -> bool {
        self.route == Route::Prefix
    }

    /// Snapshots the current frontier notification epoch before checking for work.
    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.waiters.epoch()
    }

    /// Creates a [`Waiter`] bound to a previously observed frontier epoch.
    #[must_use]
    pub fn waiter_at(&self, epoch: u64) -> Waiter {
        self.waiters.waiter_at(epoch)
    }

    /// Wakes all workers parked waiting for new frontier work or scan termination.
    pub fn notify_waiters(&self) {
        let _ = self.waiters.notify_all();
    }

    pub(crate) fn publish(&self, work: Visit, order: Option<&PriorityOrder>) {
        let step = RegionStep::for_plan(&work.plan, !work.context.evidence.is_empty());
        self.queue(work, step, order);
    }

    pub(crate) fn retry_open(&self, mut work: Visit) {
        work.opening = None;
        self.queue(work, RegionStep::RetryOpen, None);
    }

    fn queue(&self, work: Visit, step: RegionStep, order: Option<&PriorityOrder>) {
        // Score resident metadata before acquiring the lock. Preserve grant
        // precedence even when the best file has no estimate.
        let rank = order.map(|po| po.rank(&work.plan));
        let needs_grant = work.needs_grant();
        let mut state = self.state.lock();
        if state.closed {
            return;
        }
        // A live grant must never wait behind a visit needing that grant.
        // When multiple grants exist, prefer completed opens to retries.
        let admitted = work.admitted();
        let selected =
            work.selection.is_some() && (self.lazy_scout_limit() == usize::MAX || !needs_grant);
        let entry = ReadyVisit {
            rank,
            step,
            work,
            needs_grant,
        };
        if self.uses_prefix() {
            state.prefix.offer_ready(entry);
        } else if step == RegionStep::RetryOpen {
            state.retries.push_back(entry);
        } else if selected {
            state.queue.push_front(entry);
        } else if let (Some(order), Some(rank)) = (order, &entry.rank) {
            // Only compete with immediately eligible completions. Never
            // wait for a better estimate or overtake a required lease.
            let index = if admitted {
                state
                    .queue
                    .iter()
                    .take(PriorityOrder::WINDOW)
                    .take_while(|other| {
                        !other.needs_grant
                            && other
                                .rank
                                .as_ref()
                                .is_none_or(|k| order.compare(k, rank).is_le())
                    })
                    .count()
            } else {
                state.queue.len()
                    - state
                        .queue
                        .iter()
                        .rev()
                        .take(PriorityOrder::WINDOW)
                        .take_while(|other| {
                            !other.work.admitted()
                                && other
                                    .rank
                                    .as_ref()
                                    .is_some_and(|k| order.compare(k, rank).is_gt())
                        })
                        .count()
            };
            state.queue.insert(index, entry);
        } else if admitted {
            state.queue.push_front(entry);
        } else {
            state.queue.push_back(entry);
        }
        drop(state);
        let _ = self.waiters.notify_one();
    }

    /// A positioned prefix stays on the heap. Only independent files
    /// may enter the discovery lanes. Other runs can keep a local owner.
    pub(crate) fn publish_run(
        &self,
        run: Arc<PartitionRun>,
        local: bool,
    ) -> Option<Arc<PartitionRun>> {
        if self.route == Route::Independent && run.needs_admission() {
            self.push_discovery(run);
            return None;
        }
        let owner = (local && !self.uses_prefix()).then(|| {
            run.owned.store(true, Ordering::Release);
            Arc::clone(&run)
        });
        self.push_partition_run(run);
        owner
    }

    /// Registers a multi-child `PartitionRun` for `Cursor::claim_next` + `try_split` stealing.
    pub fn push_partition_run(&self, run: Arc<PartitionRun>) {
        let mut state = self.state.lock();
        if state.closed {
            return;
        }
        if self.uses_prefix() {
            state.prefix.offer_run(run);
            drop(state);
            self.notify_waiters();
            return;
        }
        // Retire exhausted cursors when publishing successors. A single
        // worker may traverse the whole input without another steal attempt.
        while state.runs.last().is_some_and(|r| r.cursor.remaining() == 0) {
            state.runs.pop();
        }
        state.runs.push(run);
        drop(state);
        let _ = self.waiters.notify_all();
    }

    /// Atomically checks `predicate(row_start, step)` on the front item of `queue`
    /// under a single mutex acquisition and pops it if `predicate` returns `true`.
    pub(super) fn pop_front_if(
        self: &Arc<Self>,
        predicate: impl FnOnce(u64, RegionStep) -> bool,
    ) -> Option<(Visit, DiscoveryHold)> {
        let mut state = self.state.lock();
        let queue = if state.queue.is_empty() {
            if state.retries.is_empty() || state.runs.iter().any(|run| run.cursor.remaining() != 0)
            {
                return None;
            }
            &mut state.retries
        } else {
            &mut state.queue
        };
        let visit = queue.front()?;
        if !predicate(visit.work.context.placement.delivery().start, visit.step) {
            return None;
        }
        let permit = self.reserve(visit.needs_grant, false)?;
        let mut work = queue.pop_front()?.work;
        if let Some(grant) = permit {
            work.opening = Some(grant);
        }
        Some((work, self.hold(&mut state)))
    }

    pub(super) fn publishing(self: &Arc<Self>) -> DiscoveryHold {
        self.hold(&mut self.state.lock())
    }

    fn hold(self: &Arc<Self>, state: &mut FrontierState) -> DiscoveryHold {
        state.discovering += 1;
        DiscoveryHold(Arc::downgrade(self))
    }

    /// Claims an unowned `PartitionRun` first, or bisect-steals the owned `PartitionRun` with the
    /// maximum remaining items (`>= 2`), strictly preferring outer `is_lazy_parent` file runs
    /// over already-open intra-file chunk runs so multi-file scans preserve per-worker file
    /// locality (`GroupValuesBytesView`) until the end-of-table tail!
    /// Unordered discovery has a separate queue and never participates in stealing.
    /// Returns `(PartitionRun, was_stolen)`.
    #[must_use]
    pub fn steal_run(&self) -> Option<(Arc<PartitionRun>, bool)> {
        let mut state = self.state.lock();
        state.runs.retain(|r| r.cursor.remaining() > 0);
        Self::try_steal_tier(&mut state.runs, true)
            .or_else(|| Self::try_steal_tier(&mut state.runs, false))
    }

    fn try_steal_tier(
        runs: &mut Vec<Arc<PartitionRun>>,
        lazy_tier: bool,
    ) -> Option<(Arc<PartitionRun>, bool)> {
        for run in runs.iter() {
            if run.is_lazy_parent == lazy_tier
                && run.cursor.remaining() > 0
                && !run.owned.swap(true, Ordering::AcqRel)
            {
                return Some((Arc::clone(run), false));
            }
        }

        loop {
            let best_idx = runs
                .iter()
                .enumerate()
                .filter_map(|(idx, r)| {
                    if r.is_lazy_parent != lazy_tier
                        || r.ranked()
                        || r.cursor.granularity() == SeekGranularity::RowGroup
                    {
                        return None;
                    }
                    let rem = r.cursor.remaining();
                    (rem >= 2).then_some((rem, idx))
                })
                .max_by_key(|&(rem, _)| rem)
                .map(|(_, idx)| idx);
            let Some(idx) = best_idx else {
                break;
            };
            let run = Arc::clone(&runs[idx]);
            if let Some(stolen_cursor) = run.cursor.try_split() {
                let stolen_run = Arc::new(run.split(stolen_cursor));
                runs.push(Arc::clone(&stolen_run));
                return Some((stolen_run, true));
            }
            runs.retain(|r| r.cursor.remaining() > 0);
        }

        runs.iter()
            .find(|r| r.is_lazy_parent == lazy_tier && r.cursor.remaining() > 0)
            .map(|r| (Arc::clone(r), r.owned.swap(true, Ordering::AcqRel)))
    }

    pub(super) fn return_output(&self, batches: &mut VecDeque<vortex_array::ArrayRef>) {
        let mut state = self.state.lock();
        if !state.cancelled {
            state.output.append(batches);
            self.has_output.store(true, Ordering::Release);
            drop(state);
            self.notify_waiters();
        }
    }

    pub(super) fn take_output(&self) -> Option<vortex_array::ArrayRef> {
        if !self.has_output.load(Ordering::Acquire) {
            return None;
        }
        let mut state = self.state.lock();
        let next = state.output.pop_front();
        self.has_output
            .store(!state.output.is_empty(), Ordering::Release);
        next
    }

    pub(super) fn cancel(&self) {
        let discarded = {
            let mut state = self.state.lock();
            state.cancelled = true;
            self.has_output.store(false, Ordering::Release);
            std::mem::take(&mut state.output)
        };
        drop(discarded);
        self.close();
    }

    pub(super) fn return_pending(&self, pending: super::worker::Handoff) {
        let mut state = self.state.lock();
        if !state.closed {
            state.returned.push(pending);
            self.has_returned.store(true, Ordering::Release);
        }
    }

    pub(super) fn take_pending(&self) -> Option<super::worker::Handoff> {
        if !self.has_returned.load(Ordering::Acquire) {
            return None;
        }
        let mut state = self.state.lock();
        let pending = state.returned.pop();
        self.has_returned
            .store(!state.returned.is_empty(), Ordering::Release);
        pending
    }

    /// Discard queued references before waking peers. Grant destructors
    /// can wake host executors and must run outside the queue lock.
    pub(crate) fn close(&self) {
        let (fold, discarded) = {
            let mut state = self.state.lock();
            if state.closed {
                return;
            }
            state.closed = true;
            self.has_discovery.store(false, Ordering::Release);
            self.has_returned.store(false, Ordering::Release);
            (
                std::mem::take(&mut state.fold),
                (
                    std::mem::take(&mut state.queue),
                    std::mem::take(&mut state.retries),
                    std::mem::take(&mut state.runs),
                    std::mem::take(&mut state.discovery),
                    std::mem::take(&mut state.prefix),
                    std::mem::take(&mut state.returned),
                ),
            )
        };
        fold.wake_peers();
        drop(discarded);
        self.notify_waiters();
    }

    /// Queued work estimate, saturating at `usize::MAX` across multiple virtual
    /// directories. The queues themselves retain their full claim counts.
    #[must_use]
    pub fn unclaimed_work(&self) -> usize {
        let state = self.state.lock();
        let queued = state.queue.len() as u128
            + state.retries.len() as u128
            + state.prefix.unclaimed
            + state.discovery.unclaimed()
            + state.returned.len() as u128
            + state.output.len() as u128
            + u128::from(state.fold.needs_driver());
        let queued = usize::try_from(queued).unwrap_or(usize::MAX);
        state.runs.iter().fold(queued, |count, run| {
            count.saturating_add(run.cursor.remaining())
        })
    }

    /// Returns `true` if there is unclaimed work or an active scout that may still produce work.
    #[must_use]
    pub fn has_unclaimed_work(&self) -> bool {
        !self.is_exhausted()
    }

    /// Returns `true` if the frontier is empty and no scouts are actively expanding.
    #[must_use]
    pub fn is_exhausted(&self) -> bool {
        self.state.lock().is_exhausted()
    }

    /// A replacement worker may already have claimed a retiring worker's
    /// pending I/O. Check the worker count under the same lock as the handoff
    /// queue so that an empty queue alone never revokes those reads.
    pub(super) fn is_drained(&self, active_workers: &AtomicUsize) -> bool {
        let state = self.state.lock();
        active_workers.load(Ordering::Acquire) == 0 && state.is_exhausted()
    }
}

#[cfg(all(test, not(all(loom, feature = "loom"))))]
mod tests {
    use std::sync::Arc;

    use futures::future::BoxFuture;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_error::VortexResult;

    use super::{
        DiscoveryClaim, Frontier, PartitionRun, Placement, PriorityOrder, RegionContext, Selection,
        Visit,
    };
    use crate::plan::{
        AggRequest, ConstantLeaf, IoCx, LazyLayout, LazyNode, Plan, RowSet, SeekGranularity, root,
    };
    use vortex_array::scalar::Scalar;

    fn run(children: Vec<Arc<Plan>>, granularity: SeekGranularity) -> Arc<PartitionRun> {
        let plan = Plan::from_partitions(children[0].dtype().clone(), children);
        let Plan::RowSequence(sequence) = plan.as_ref() else {
            panic!("expected partitions")
        };
        Arc::new(PartitionRun::from_sequence(0, sequence, false, granularity))
    }

    #[derive(Debug)]
    struct DummyLazyFile {
        score: Option<Scalar>,
        dtype: DType,
    }

    impl LazyNode for DummyLazyFile {
        fn layout(&self) -> LazyLayout<'_> {
            LazyLayout::Opaque
        }

        fn visit_summary(&self, _: &AggRequest, _: usize) -> Option<Scalar> {
            self.score.clone()
        }

        fn row_count(&self) -> u64 {
            16
        }

        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn expand<'a>(
            &'a self,
            _request: &'a crate::format::ScanRequest,
            _io: &'a mut IoCx<'_>,
        ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
            Box::pin(async move {
                Ok(
                    crate::plan::ConstantLeaf::new(vortex_array::scalar::Scalar::from(0_i32), 16)
                        .into_plan(),
                )
            })
        }
    }

    #[test]
    fn opened_files_compete_with_peers_after_required_work() -> VortexResult<()> {
        let dtype = DType::Primitive(PType::F64, Nullability::Nullable);
        let order = PriorityOrder::descending(root().bind(&dtype)?);
        for cap in [usize::MAX, 5] {
            let frontier = Arc::new(Frontier::new());
            frontier.set_lazy_scout_limit(cap);
            frontier.publish(
                Visit {
                    plan: ConstantLeaf::new(Scalar::from(1_i32), 1).into_plan(),
                    context: RegionContext {
                        placement: Placement::root(0, crate::plan::RowDomain::Exact(1), false),
                        ..Default::default()
                    },
                    satisfaction: Default::default(),
                    cache: None,
                    opening: None,
                    selection: Some(Selection {
                        rows: RowSet::from_range(0..1),
                        opaque: false,
                    }),
                },
                None,
            );
            for (index, score) in [
                Some(Scalar::from(f64::NAN)),
                Some(Scalar::from(1.0_f64)),
                None,
                Some(Scalar::from(9.0_f64)),
                Some(Scalar::from(9_i64)),
            ]
            .into_iter()
            .enumerate()
            {
                let start = index as u64 * 16;
                let plan = Arc::new(Plan::Lazy(Arc::new(DummyLazyFile {
                    dtype: dtype.clone(),
                    score,
                })));
                let context = RegionContext {
                    placement: Placement::root(start, crate::plan::RowDomain::Exact(16), false),
                    resources: super::admission::RegionResources {
                        file: frontier.reserve(true, false).unwrap(),
                        ..Default::default()
                    },
                    ..Default::default()
                };
                frontier.publish(
                    Visit::whole(plan, Default::default(), context),
                    Some(&order),
                );
            }
            assert!(
                frontier
                    .pop_front_if(|_, _| true)
                    .unwrap()
                    .0
                    .selection
                    .is_some()
            );
            for start in [48, 16, 0, 32, 64] {
                let (work, _hold) = frontier.pop_front_if(|_, _| true).unwrap();
                assert_eq!(work.context.placement.delivery().start, start);
            }
            assert!(frontier.is_exhausted());
        }
        Ok(())
    }

    #[test]
    fn reverse_runs_share_partitions_and_reflect_uneven_ranges() {
        let children = [2, 0, 5].map(|rows| {
            crate::plan::ConstantLeaf::new(vortex_array::scalar::Scalar::from(0_i32), rows)
                .into_plan()
        });
        let plan = Plan::from_partitions(children[0].dtype().clone(), Vec::from(children));
        let Plan::RowSequence(sequence) = plan.as_ref() else {
            panic!("expected partitions")
        };
        let forward = PartitionRun::from_sequence(11, sequence, false, SeekGranularity::Row);
        let reverse = PartitionRun::from_sequence(11, sequence, true, SeekGranularity::Row);
        let crate::plan::RowSequence::Stored(children) = sequence else {
            panic!("expected stored partitions")
        };
        assert_eq!(Arc::strong_count(&children[2]), 1);
        assert_eq!(forward.row_range(2), Some(13..18));
        for (index, expected) in [11..16, 16..16, 16..18].into_iter().enumerate() {
            let (range, child) = reverse.materialize_child(index, None).unwrap().unwrap();
            assert_eq!(range, expected);
            assert!(Arc::ptr_eq(&child, &children[2 - index]));
        }
    }

    #[test]
    fn reverse_sparse_steal_keeps_proofs_physical_and_retires_only_the_gap() {
        let children = [3, 10, 0, 50, 5, 7].map(|rows| {
            crate::plan::ConstantLeaf::new(vortex_array::scalar::Scalar::from(0_i32), rows)
                .into_plan()
        });
        let plan = Plan::from_partitions(children[0].dtype().clone(), Vec::from(children));
        let Plan::RowSequence(sequence) = plan.as_ref() else {
            panic!("expected sequence")
        };
        let (run, covered) = PartitionRun::from_sequence(100, sequence, true, SeekGranularity::Row)
            .with_selection(RowSet::from_indices(vec![4, 66]), true)
            .unwrap();
        // The retained physical children are 3..13 and 63..68 in a 75-row parent.
        assert_eq!(covered, 107..172);
        let tail = run.split(run.cursor.try_split().unwrap());
        let first = run.cursor.claim_next().unwrap();
        let last = tail.cursor.claim_next().unwrap();
        assert_eq!(run.row_range(first), Some(107..112));
        assert_eq!(run.gap_after(first), Some(112..162));
        assert_eq!(tail.row_range(last), Some(162..172));
        assert_eq!(tail.gap_after(last), None);
        for (child, span, rows) in [
            (run.child(first).unwrap(), 63..68, 3..4),
            (tail.child(last).unwrap(), 3..13, 1..2),
        ] {
            assert_eq!(child.local.unwrap().rows(), span);
            let selection = child
                .selection(&mut Default::default(), &mut Default::default())
                .unwrap()
                .unwrap();
            assert_eq!(selection.rows, RowSet::from_range(rows));
            assert!(selection.opaque);
        }
    }

    #[test]
    fn steal_run_balances_100_items_across_18_workers_without_exponential_skew() {
        let children: Vec<Arc<Plan>> = (0..100)
            .map(|_| {
                crate::plan::ConstantLeaf::new(vortex_array::scalar::Scalar::from(0_i32), 1)
                    .into_plan()
            })
            .collect();
        let frontier = Arc::new(Frontier::new());
        frontier.push_partition_run(run(children, SeekGranularity::Row));

        let mut runs = Vec::with_capacity(18);
        for i in 0..18 {
            let (run, stolen) = frontier.steal_run().expect("run available");
            assert_eq!(stolen, i > 0);
            assert_eq!(run.visit_count, 100);
            runs.push(run);
        }

        let sizes: Vec<usize> = runs.iter().map(|r| r.cursor.remaining()).collect();
        let total: usize = sizes.iter().sum();
        assert_eq!(total, 100);
        let max_size = *sizes.iter().max().expect("non-empty");
        let min_size = *sizes.iter().min().expect("non-empty");
        assert!(
            max_size <= 8 && min_size >= 3,
            "expected balanced bisection across 18 workers, got {sizes:?}"
        );
    }

    #[test]
    fn discovery_never_steals_or_strands_the_next_file() {
        let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
        let children = (0..100)
            .map(|_| {
                Arc::new(Plan::Lazy(Arc::new(DummyLazyFile {
                    score: None,
                    dtype: dtype.clone(),
                })))
            })
            .collect();
        let frontier = Arc::new(Frontier::new());
        frontier.set_lazy_scout_limit(2);
        frontier.push_discovery(run(children, SeekGranularity::Row));
        let DiscoveryClaim::Child(_, 0, held, hold) = frontier.discover(true) else {
            panic!("first file")
        };
        drop(hold);
        for next in 1..100 {
            assert!(frontier.steal_run().is_none());
            let DiscoveryClaim::Child(_, index, _grant, hold) = frontier.discover(true) else {
                panic!("next file")
            };
            assert_eq!(index, next);
            if next < 99 {
                assert!(matches!(frontier.discover(true), DiscoveryClaim::Blocked));
            }
            drop(hold);
        }
        drop(held);
        assert!(frontier.is_exhausted());
        assert_eq!(frontier.lazy_scout_counts(), (0, 2));
    }

    #[test]
    fn unsplittable_run_shares_its_head_with_a_peer() {
        let chunk = crate::plan::ConstantLeaf::new(vortex_array::scalar::Scalar::from(0_i32), 1)
            .into_plan();
        let frontier = Arc::new(Frontier::new());
        frontier.push_partition_run(run(vec![chunk; 4], SeekGranularity::RowGroup));
        let (owner, _) = frontier.steal_run().expect("owner");
        assert_eq!(owner.cursor.claim_next(), Some(0));
        let (peer, shared) = frontier.steal_run().expect("peer");
        assert!(shared && Arc::ptr_eq(&owner, &peer));
        assert_eq!(peer.cursor.claim_next(), Some(1));
        assert_eq!(owner.cursor.claim_batch(4), Some((2, 4)));
        assert!(frontier.is_exhausted());
    }
}
