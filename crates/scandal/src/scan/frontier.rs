//! Coarse lock-amortized `Frontier` (`Scout` back / pruned `Lease` front) with `ConcatRun` bisect-on-steal.

mod admission;
mod discovery;
pub(crate) use discovery::DiscoveryClaim;
mod prefix;
pub(crate) use admission::{LazyScoutPermit, RegionContext};
pub(crate) use prefix::PrefixWork;

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use parking_lot::Mutex;
use smallvec::SmallVec;

use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_err};

use crate::kernel::Cursor;
use crate::plan::{
    Concat, ConjunctSatisfaction, EvidenceSource, Plan, PlanSequence, RowSet, ScanQuery,
    SeekGranularity,
};
use crate::sync::{WaitQueue, Waiter};

/// Inline-allocated per-conjunct satisfaction vector (`0` heap allocs for `<= 8` conjuncts on `None`/`All`).
pub type SatisfactionVec = SmallVec<[ConjunctSatisfaction; 8]>;

/// Retained outer [`EvidenceSource`] anchored at its global `base_row_offset` so descendant
/// [`Scout`]s, [`ConcatRun`]s, and [`Lease`]s can re-evaluate dynamic conjunct zone proofs
/// whenever dynamic filter versions advance mid-scan (`P1-11`).
#[derive(Clone, Debug)]
pub(crate) struct RetainedEvidence {
    pub(crate) source: Arc<dyn EvidenceSource>,
    pub(crate) base_row_offset: u64,
    pub(crate) evaluated_dyn_gens: SmallVec<[u64; 4]>,
}

/// A metadata-scout unit at the back of the `Frontier`.
#[derive(Clone, Debug)]
pub struct Scout {
    pub row_range: Range<u64>,
    pub plan: Arc<Plan>,
}

/// A pruned work unit at the front of the `Frontier` (DFS priority for TTFB / `LIMIT`).
#[derive(Clone, Debug)]
pub struct Lease {
    pub row_range: Range<u64>,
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
            row_range,
            live_rows,
            plan,
            lease_evidence: RegionContext::default(),
            has_opaque_deletes: false,
        }
    }

    #[inline]
    #[must_use]
    pub(crate) fn with_evidence(
        row_range: Range<u64>,
        live_rows: RowSet,
        plan: Arc<Plan>,
        lease_evidence: RegionContext,
    ) -> Self {
        Self {
            row_range,
            live_rows,
            plan,
            lease_evidence,
            has_opaque_deletes: false,
        }
    }

    #[inline]
    #[must_use]
    pub(crate) fn with_opaque_deletes(mut self, has_opaque_deletes: bool) -> Self {
        self.has_opaque_deletes |= has_opaque_deletes;
        self
    }
}

/// Work item popped from `Frontier`.
#[derive(Clone, Debug)]
pub enum FrontierWork {
    Lease(Lease),
    Scout(Scout),
}

/// Visiting a concat changes only the ordinal mapping. Even a priority
/// permutation shares the original physical child table and offsets.
#[derive(Clone, Debug)]
enum VisitOrder {
    Forward,
    Reverse,
    Priority(Arc<[usize]>),
}

impl VisitOrder {
    fn index(&self, len: usize, ordinal: usize) -> usize {
        match self {
            Self::Forward => ordinal,
            Self::Reverse => len - 1 - ordinal,
            Self::Priority(indices) => indices[ordinal],
        }
    }
}

/// Backing child source for a [`ConcatRun`].
#[derive(Clone, Debug)]
enum RunSource {
    Eager {
        base_offset: u64,
        children: Concat,
        order: VisitOrder,
    },
    Sequence {
        base_offset: u64,
        sequence: Arc<dyn PlanSequence>,
        selection: Option<Arc<SequenceSelection>>,
    },
}

/// Selection in the original sequence's row coordinates, shared across stolen cursors.
#[derive(Debug)]
pub(crate) struct SequenceSelection {
    /// Global start of the first retained child, computed outside the frontier lock.
    first_start: u64,
    pub(crate) live_rows: RowSet,
    pub(crate) has_opaque_deletes: bool,
}

/// Shared multi-child run with a bisectable execution cursor.
#[derive(Debug)]
pub struct ConcatRun {
    pub cursor: Cursor,
    pub initial_len: usize,
    /// At least one child may need a discovery grant before expansion.
    pub is_lazy_parent: bool,
    source: RunSource,
    pub owned: AtomicBool,
    pub(crate) satisfaction: SatisfactionVec,
    retained_evidence: RegionContext,
    grant: Option<Arc<Mutex<admission::RunGrant>>>,
}

impl ConcatRun {
    /// Root, resident and newly discovered partitions all use the same
    /// translation from physical ordinals to traversal order.
    pub(super) fn for_plan(
        start: u64,
        plan: &Plan,
        reverse: bool,
        priority: Option<&super::PriorityOrder>,
    ) -> Option<Self> {
        match plan {
            Plan::Concat(children) if children.len() > 1 => Some(Self::from_concat(
                start,
                children,
                reverse,
                priority,
                SeekGranularity::Row,
            )),
            Plan::Sequence(seq) if seq.region_count() > 1 => {
                let sequence: Arc<dyn PlanSequence> = if reverse {
                    Arc::new(super::driver::ReversedPlanSequence::new(Arc::clone(seq)))
                } else {
                    Arc::clone(seq)
                };
                Some(Self::from_sequence(start, sequence, SeekGranularity::Row))
            }
            _ => None,
        }
    }

    /// Bind traversal order without copying children or rebuilding their offsets.
    #[must_use]
    pub fn from_concat(
        base_offset: u64,
        children: &Concat,
        reverse: bool,
        priority: Option<&super::PriorityOrder>,
        seek_granularity: SeekGranularity,
    ) -> Self {
        let order = if reverse {
            VisitOrder::Reverse
        } else if let Some(indices) = priority.and_then(|p| p.order_concat_children(children)) {
            VisitOrder::Priority(indices)
        } else {
            VisitOrder::Forward
        };
        Self {
            cursor: Cursor::new(0, children.len(), seek_granularity),
            initial_len: children.len(),
            is_lazy_parent: children.unopened_files() > 0,
            source: RunSource::Eager {
                base_offset,
                children: children.clone(),
                order,
            },
            owned: AtomicBool::new(false),
            satisfaction: SatisfactionVec::new(),
            retained_evidence: RegionContext::default(),
            grant: None,
        }
    }

    /// Creates a new `ConcatRun` over a lazy synchronous [`PlanSequence`] with zero upfront child
    /// or range allocation.
    #[must_use]
    pub fn from_sequence(
        base_offset: u64,
        sequence: Arc<dyn PlanSequence>,
        seek_granularity: SeekGranularity,
    ) -> Self {
        let count = sequence.region_count();
        Self {
            cursor: Cursor::new(0, count, seek_granularity),
            initial_len: count,
            is_lazy_parent: sequence.may_open_files(),
            source: RunSource::Sequence {
                base_offset,
                sequence,
                selection: None,
            },
            owned: AtomicBool::new(false),
            satisfaction: SatisfactionVec::new(),
            retained_evidence: RegionContext::default(),
            grant: None,
        }
    }

    /// Restrict the cursor before granting or publishing work. Keep the original
    /// child ordinals so splitting, materialization and proof slicing agree.
    /// Return whole-child coverage in traversal order for ordered gap retirement.
    pub(crate) fn with_selection(
        mut self,
        live_rows: RowSet,
        has_opaque_deletes: bool,
        reverse: bool,
    ) -> VortexResult<(Self, Range<u64>)> {
        let RunSource::Sequence {
            base_offset,
            sequence,
            selection,
        } = &mut self.source
        else {
            return Err(vortex_err!("expected a virtual sequence"));
        };
        let total = sequence.row_count();
        let Some(mut bounds) = live_rows.bounds() else {
            return Err(vortex_err!("expected a nonempty sequence selection"));
        };
        if bounds.end > total {
            return Err(vortex_err!("selection exceeds sequence extent"));
        }
        if reverse {
            bounds = total - bounds.end..total - bounds.start;
        }
        let locate = |row| {
            sequence
                .child_index_at_row(row)
                .ok_or_else(|| vortex_err!("no sequence child covers row {row}"))
        };
        let mut covered = 0..total;
        if bounds != covered {
            let first = locate(bounds.start)?;
            let last = if bounds.end - bounds.start == 1 {
                first
            } else {
                locate(bounds.end - 1)?
            };
            self.cursor = Cursor::new(first, last + 1, self.cursor.granularity());
            covered = sequence.child_row_range(first).start..sequence.child_row_range(last).end;
        }
        let covered =
            base_offset.saturating_add(covered.start)..base_offset.saturating_add(covered.end);
        *selection = Some(Arc::new(SequenceSelection {
            first_start: covered.start,
            live_rows,
            has_opaque_deletes,
        }));
        Ok((self, covered))
    }

    /// Map a reverse scan's reflected child range back to physical row coordinates
    /// before slicing both the selection and its ancestor predicate proofs.
    pub(crate) fn child_selection(
        &self,
        idx: usize,
        reverse: bool,
    ) -> Option<(Range<u64>, &SequenceSelection)> {
        let RunSource::Sequence {
            sequence,
            selection: Some(selection),
            ..
        } = &self.source
        else {
            return None;
        };
        let mut range = sequence.child_row_range(idx);
        if reverse {
            let rows = sequence.row_count();
            range = rows - range.end..rows - range.start;
        }
        Some((range, selection))
    }

    #[must_use]
    pub(crate) fn with_satisfaction(mut self, satisfaction: SatisfactionVec) -> Self {
        self.satisfaction = satisfaction;
        self
    }

    /// Returns the global row range for child `idx`, or `None` if out of bounds.
    #[must_use]
    pub fn row_range(&self, idx: usize) -> Option<Range<u64>> {
        if idx >= self.initial_len {
            return None;
        }
        let (base, range) = match &self.source {
            RunSource::Eager {
                base_offset,
                children,
                order,
            } => {
                let mut range = children.scheduling_range(order.index(children.len(), idx));
                if matches!(order, VisitOrder::Reverse) {
                    let rows = children.domain().estimate();
                    range = rows - range.end..rows - range.start;
                }
                (*base_offset, range)
            }
            RunSource::Sequence {
                base_offset,
                sequence,
                ..
            } => (*base_offset, sequence.child_row_range(idx)),
        };
        Some(base.saturating_add(range.start)..base.saturating_add(range.end))
    }

    /// Returns the `DType` if this run is backed by a [`PlanSequence`].
    #[must_use]
    pub fn sequence_dtype(&self) -> Option<&DType> {
        match &self.source {
            RunSource::Eager { .. } => None,
            RunSource::Sequence { sequence, .. } => Some(sequence.dtype()),
        }
    }

    /// Materializes `(row_range, plan)` for child `idx`, forwarding `query` to [`PlanSequence`].
    pub fn materialize_child(
        &self,
        idx: usize,
        query: Option<&ScanQuery>,
    ) -> VortexResult<Option<(Range<u64>, Arc<Plan>)>> {
        let Some(range) = self.row_range(idx) else {
            return Ok(None);
        };
        let child = match &self.source {
            RunSource::Eager {
                children, order, ..
            } => Arc::clone(&children[order.index(children.len(), idx)]),
            RunSource::Sequence { sequence, .. } => sequence.materialize(idx, query)?,
        };
        Ok(Some((range, child)))
    }
}

#[derive(Debug, Default)]
struct FrontierState {
    prefix: prefix::PrefixQueue,
    discovery: discovery::Discovery,
    queue: VecDeque<(FrontierWork, SatisfactionVec, RegionContext)>,
    runs: Vec<Arc<ConcatRun>>,
    active_scouts: usize,
    closed: bool,
    returned: Vec<super::worker::Handoff>,
    output: VecDeque<vortex_array::ArrayRef>,
    cancelled: bool,
}

impl FrontierState {
    fn is_exhausted(&self) -> bool {
        (self.closed || self.active_scouts == 0)
            && self.output.is_empty()
            && self.returned.is_empty()
            && self.prefix.unclaimed == 0
            && self.discovery.unclaimed() == 0
            && self.queue.is_empty()
            && self.runs.iter().all(|r| r.cursor.remaining() == 0)
    }
}

/// Coarse lock-amortized `Frontier` (`Lease`s at front, `Scout`s at back, `ConcatRun`s for bisect-on-steal).
///
/// `queue`, `runs`, and `active_scouts` live inside a single coarse [`Mutex`] (touched once per
/// chunk/scout), making `pop_with_satisfaction`, `push_*`, `finish_scout`, and `is_exhausted`
/// trivially linearizable by construction without hand-rolled lock/atomic ordering.
#[derive(Debug, Default)]
pub struct Frontier {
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

    /// Pushes a pruned `Lease` to the front (DFS priority for TTFB / `LIMIT`).
    pub fn push_lease(&self, lease: Lease) {
        self.push_lease_with_satisfaction(lease, SatisfactionVec::new());
    }

    pub(crate) fn push_lease_with_satisfaction(&self, lease: Lease, satisfaction: SatisfactionVec) {
        let mut state = self.state.lock();
        if state.closed {
            return;
        }
        let needs_capacity = self.lazy_scout_limit() != usize::MAX
            && lease.lease_evidence.grant.is_none()
            && lease.plan.is_unopened_file();
        let item = (
            FrontierWork::Lease(lease),
            satisfaction,
            RegionContext::default(),
        );
        if needs_capacity {
            state.queue.push_back(item);
        } else {
            state.queue.push_front(item);
        }
        drop(state);
        let _ = self.waiters.notify_one();
    }

    /// Pushes a `Scout` to the back.
    pub fn push_scout(&self, scout: Scout) {
        self.push_scout_with_satisfaction(scout, SatisfactionVec::new());
    }

    pub(crate) fn push_scout_with_satisfaction(&self, scout: Scout, satisfaction: SatisfactionVec) {
        self.push_scout_with_context(scout, satisfaction, RegionContext::default());
    }

    pub(crate) fn push_scout_with_context(
        &self,
        scout: Scout,
        satisfaction: SatisfactionVec,
        retained_evidence: RegionContext,
    ) {
        let mut state = self.state.lock();
        if state.closed {
            return;
        }
        // An already-admitted child can release a grant. Never queue it
        // behind a sibling that needs this very grant to start.
        let admitted = retained_evidence.grant.is_some();
        let entry = (FrontierWork::Scout(scout), satisfaction, retained_evidence);
        if admitted {
            state.queue.push_front(entry);
        } else {
            state.queue.push_back(entry);
        }
        drop(state);
        let _ = self.waiters.notify_one();
    }

    /// Registers a multi-child `ConcatRun` for `Cursor::claim_next` + `try_split` stealing.
    pub fn push_concat_run(&self, run: Arc<ConcatRun>) {
        let mut state = self.state.lock();
        if state.closed {
            return;
        }
        state.runs.push(run);
        drop(state);
        let _ = self.waiters.notify_all();
    }

    /// Returns the starting row of the front item in `queue`, if any, without popping it.
    #[must_use]
    pub(crate) fn peek_front_row_start(&self) -> Option<u64> {
        let state = self.state.lock();
        state.queue.front().map(|(work, _, _)| match work {
            FrontierWork::Lease(l) => l.row_range.start,
            FrontierWork::Scout(s) => s.row_range.start,
        })
    }

    /// Atomically checks `predicate(row_start, is_lazy_scout)` on the front item of `queue`
    /// under a single mutex acquisition and pops it if `predicate` returns `true`.
    /// Increments `active_scouts` when returning a `Scout`.
    #[must_use]
    pub(crate) fn pop_front_if(
        &self,
        predicate: impl FnOnce(u64, bool) -> bool,
    ) -> Option<(FrontierWork, SatisfactionVec, RegionContext)> {
        let mut state = self.state.lock();
        let (row_start, is_lazy_scout) = match state.queue.front()? {
            (FrontierWork::Lease(l), _, _) => (l.row_range.start, l.plan.is_unopened_file()),
            (FrontierWork::Scout(s), _, _) => (s.row_range.start, s.plan.is_unopened_file()),
        };
        if !predicate(row_start, is_lazy_scout) {
            return None;
        }
        let (work, _, context) = state.queue.front()?;
        let permit = self.reserve(work.needs_grant(context), false)?;
        let (mut work, satisfaction, mut retained_evidence) = state.queue.pop_front()?;
        if let Some(grant) = permit {
            work.attach(&mut retained_evidence, grant);
        }
        if matches!(work, FrontierWork::Scout(_)) {
            state.active_scouts += 1;
        }
        Some((work, satisfaction, retained_evidence))
    }

    /// Pops the next unit of work (`Lease`s first, then `Scout`s).
    /// Increments `active_scouts` when returning a `Scout`.
    #[must_use]
    pub fn pop(&self) -> Option<FrontierWork> {
        self.pop_with_satisfaction().map(|(work, _)| work)
    }

    #[must_use]
    pub(crate) fn pop_with_satisfaction(&self) -> Option<(FrontierWork, SatisfactionVec)> {
        self.pop_with_context().map(|(work, sat, _)| (work, sat))
    }

    #[must_use]
    pub(crate) fn pop_with_context(
        &self,
    ) -> Option<(FrontierWork, SatisfactionVec, RegionContext)> {
        self.pop_front_if(|_, _| true)
    }

    /// Claims an unowned `ConcatRun` first, or bisect-steals the owned `ConcatRun` with the
    /// maximum remaining items (`>= 2`), strictly preferring outer `is_lazy_parent` file runs
    /// over already-open intra-file chunk runs so multi-file scans preserve per-worker file
    /// locality (`GroupValuesBytesView`) until the end-of-table tail!
    /// Unordered discovery has a separate queue and never participates in stealing.
    /// Returns `(ConcatRun, was_stolen)`.
    #[must_use]
    pub fn steal_run(&self) -> Option<(Arc<ConcatRun>, bool)> {
        let mut state = self.state.lock();
        state.runs.retain(|r| r.cursor.remaining() > 0);
        Self::try_steal_tier(&mut state.runs, true)
            .or_else(|| Self::try_steal_tier(&mut state.runs, false))
    }

    fn try_steal_tier(
        runs: &mut Vec<Arc<ConcatRun>>,
        lazy_tier: bool,
    ) -> Option<(Arc<ConcatRun>, bool)> {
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
                let stolen_run = Arc::new(ConcatRun {
                    cursor: stolen_cursor,
                    initial_len: run.initial_len,
                    is_lazy_parent: run.is_lazy_parent,
                    source: run.source.clone(),
                    owned: AtomicBool::new(true),
                    satisfaction: run.satisfaction.clone(),
                    retained_evidence: run.retained_evidence.clone(),
                    grant: run.grant.clone(),
                });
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
        let discarded = {
            let mut state = self.state.lock();
            if state.closed {
                return;
            }
            state.closed = true;
            self.has_discovery.store(false, Ordering::Release);
            self.has_returned.store(false, Ordering::Release);
            (
                std::mem::take(&mut state.queue),
                std::mem::take(&mut state.runs),
                std::mem::take(&mut state.discovery),
                std::mem::take(&mut state.prefix),
                std::mem::take(&mut state.returned),
            )
        };
        drop(discarded);
        self.notify_waiters();
    }

    /// Marks a `Scout` expansion as started.
    pub fn begin_scout(&self) {
        self.state.lock().active_scouts += 1;
    }

    /// Marks a `Scout` expansion as finished and wakes parked workers if no scouts remain active.
    pub fn finish_scout(&self) {
        let reached_zero = {
            let mut state = self.state.lock();
            state.active_scouts = state.active_scouts.saturating_sub(1);
            state.active_scouts == 0
        };
        if reached_zero {
            let _ = self.waiters.notify_all();
        }
    }

    /// Queued work estimate, saturating at `usize::MAX` across multiple virtual
    /// directories. The queues themselves retain their full claim counts.
    #[must_use]
    pub fn unclaimed_work(&self) -> usize {
        let state = self.state.lock();
        let queued = state.queue.len() as u128
            + state.prefix.unclaimed
            + state.discovery.unclaimed()
            + state.returned.len() as u128
            + state.output.len() as u128;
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

    use super::{ConcatRun, DiscoveryClaim, Frontier};
    use crate::plan::{IoCx, LazyNode, Plan, SeekGranularity};

    fn run(children: Vec<Arc<Plan>>, granularity: SeekGranularity) -> Arc<ConcatRun> {
        let plan = Plan::concat(children[0].dtype().clone(), children);
        let Plan::Concat(children) = plan.as_ref() else {
            panic!("expected partitions")
        };
        Arc::new(ConcatRun::from_concat(
            0,
            children,
            false,
            None,
            granularity,
        ))
    }

    #[derive(Debug)]
    struct DummyLazyFile {
        dtype: DType,
    }

    impl LazyNode for DummyLazyFile {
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
    fn reverse_runs_share_partitions_and_reflect_uneven_ranges() {
        let children = [2, 0, 5].map(|rows| {
            crate::plan::ConstantLeaf::new(vortex_array::scalar::Scalar::from(0_i32), rows)
                .into_plan()
        });
        let plan = Plan::concat(children[0].dtype().clone(), Vec::from(children));
        let Plan::Concat(children) = plan.as_ref() else {
            panic!("expected partitions")
        };
        let forward = ConcatRun::from_concat(11, children, false, None, SeekGranularity::Row);
        let reverse = ConcatRun::from_concat(11, children, true, None, SeekGranularity::Row);
        assert_eq!(Arc::strong_count(&children[2]), 1);
        assert_eq!(forward.row_range(2), Some(13..18));
        for (index, expected) in [11..16, 16..16, 16..18].into_iter().enumerate() {
            let (range, child) = reverse.materialize_child(index, None).unwrap().unwrap();
            assert_eq!(range, expected);
            assert!(Arc::ptr_eq(&child, &children[2 - index]));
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
        let frontier = Frontier::new();
        frontier.push_concat_run(run(children, SeekGranularity::Row));

        let mut runs = Vec::with_capacity(18);
        for i in 0..18 {
            let (run, stolen) = frontier.steal_run().expect("run available");
            assert_eq!(stolen, i > 0);
            assert_eq!(run.initial_len, 100);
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
                    dtype: dtype.clone(),
                })))
            })
            .collect();
        let frontier = Frontier::new();
        frontier.set_lazy_scout_limit(2);
        frontier.push_discovery(run(children, SeekGranularity::Row));
        let DiscoveryClaim::Child(_, 0, held) = frontier.discover(true) else {
            panic!("first file")
        };
        frontier.finish_scout();
        for next in 1..100 {
            assert!(frontier.steal_run().is_none());
            let DiscoveryClaim::Child(_, index, _grant) = frontier.discover(true) else {
                panic!("next file")
            };
            assert_eq!(index, next);
            if next < 99 {
                assert!(matches!(frontier.discover(true), DiscoveryClaim::Blocked));
            }
            frontier.finish_scout();
        }
        drop(held);
        assert!(frontier.is_exhausted());
        assert_eq!(frontier.lazy_scout_counts(), (0, 2));
    }

    #[test]
    fn unsplittable_run_shares_its_head_with_a_peer() {
        let chunk = crate::plan::ConstantLeaf::new(vortex_array::scalar::Scalar::from(0_i32), 1)
            .into_plan();
        let frontier = Frontier::new();
        frontier.push_concat_run(run(vec![chunk; 4], SeekGranularity::RowGroup));
        let (owner, _) = frontier.steal_run().expect("owner");
        assert_eq!(owner.cursor.claim_next(), Some(0));
        let (peer, shared) = frontier.steal_run().expect("peer");
        assert!(shared && Arc::ptr_eq(&owner, &peer));
        assert_eq!(peer.cursor.claim_next(), Some(1));
        assert_eq!(owner.cursor.claim_batch(4), Some((2, 4)));
        assert!(frontier.is_exhausted());
    }
}

#[cfg(all(test, loom, feature = "loom"))]
mod loom_tests {
    use loom::sync::Arc;
    use loom::sync::Mutex;
    use loom::sync::atomic::{AtomicUsize, Ordering};
    use loom::thread;

    /// Verifies the exact linearizability contract of `Frontier::pop_with_satisfaction`,
    /// `push_lease`, `finish_scout`, and `is_exhausted`: an observer thread must NEVER see
    /// `is_exhausted() == true` while a scout is transitioning a queued scout into a queued lease.
    #[test]
    fn loom_frontier_pop_scout_and_is_exhausted_linearizable() {
        loom::model(|| {
            struct ModelFrontier {
                inner: Mutex<Vec<u8>>, // 1 = Scout, 2 = Lease
                active_scouts: AtomicUsize,
            }

            let f = Arc::new(ModelFrontier {
                inner: Mutex::new(vec![1]),
                active_scouts: AtomicUsize::new(0),
            });

            // Thread 1: pop Scout (holding `inner` across `active_scouts += 1`), push Lease, finish_scout.
            let f1 = Arc::clone(&f);
            let t1 = thread::spawn(move || {
                let popped = {
                    let mut g = f1.inner.lock().unwrap();
                    let item = g.pop();
                    if item == Some(1) {
                        f1.active_scouts.fetch_add(1, Ordering::AcqRel);
                    }
                    item
                };
                if popped == Some(1) {
                    f1.inner.lock().unwrap().push(2);
                    f1.active_scouts.fetch_sub(1, Ordering::AcqRel);
                }
            });

            // Thread 2: check `is_exhausted()` concurrently — because a Lease is always produced
            // and never popped by anyone, `is_exhausted()` MUST NEVER return true!
            let f2 = Arc::clone(&f);
            let t2 = thread::spawn(move || {
                let exhausted = if f2.active_scouts.load(Ordering::Acquire) != 0 {
                    false
                } else {
                    let g = f2.inner.lock().unwrap();
                    g.is_empty() && f2.active_scouts.load(Ordering::Acquire) == 0
                };
                assert!(
                    !exhausted,
                    "is_exhausted falsely returned true while scout/lease work existed"
                );
            });

            t1.join().unwrap();
            t2.join().unwrap();
            assert_eq!(f.active_scouts.load(Ordering::Acquire), 0);
            assert_eq!(*f.inner.lock().unwrap(), vec![2]);
        });
    }
}
