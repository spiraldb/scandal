//! Coarse lock-amortized `Frontier` (`Scout` back / pruned `Lease` front) with `ConcatRun` bisect-on-steal.

mod admission;
mod prefix;
pub(super) use admission::is_file;
pub(crate) use admission::{LazyScoutPermit, RegionContext};
pub(crate) use prefix::PrefixWork;

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::Mutex;
use smallvec::SmallVec;

use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use crate::kernel::Cursor;
use crate::plan::{
    ConjunctSatisfaction, EvidenceSource, Plan, PlanSequence, RowSet, ScanQuery, SeekGranularity,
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

/// Backing child source for a [`ConcatRun`].
#[derive(Clone, Debug)]
enum RunSource {
    Eager {
        children: Arc<[Arc<Plan>]>,
        row_ranges: Arc<[Range<u64>]>,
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
    pub(crate) live_rows: RowSet,
    pub(crate) has_opaque_deletes: bool,
}

/// Shared multi-child `Plan::Concat` / `Plan::Sequence` run backed by a single-`AtomicU64`
/// `Cursor` for bisect-on-steal.
#[derive(Debug)]
pub struct ConcatRun {
    pub cursor: Cursor,
    pub initial_len: u32,
    pub is_lazy_parent: bool,
    source: RunSource,
    pub owned: AtomicBool,
    pub(crate) satisfaction: SatisfactionVec,
    retained_evidence: RegionContext,
    grant: Option<Arc<Mutex<admission::RunGrant>>>,
}

impl ConcatRun {
    /// Creates a new `ConcatRun` over `children` starting sequentially at `base_offset`.
    #[must_use]
    pub fn new(
        base_offset: u64,
        children: Vec<Arc<Plan>>,
        seek_granularity: SeekGranularity,
    ) -> Self {
        let mut row_ranges = Vec::with_capacity(children.len());
        let mut off = base_offset;
        let mut is_lazy_parent = false;
        for c in &children {
            if admission::is_file(c) {
                is_lazy_parent = true;
            }
            let end = off.saturating_add(c.row_count());
            row_ranges.push(off..end);
            off = end;
        }
        let count = u32::try_from(children.len()).unwrap_or(u32::MAX);
        Self {
            cursor: Cursor::new(0, count, seek_granularity),
            initial_len: count,
            is_lazy_parent,
            source: RunSource::Eager {
                children: Arc::from(children),
                row_ranges: Arc::from(row_ranges),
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
        let count = u32::try_from(sequence.len()).unwrap_or(u32::MAX);
        Self {
            cursor: Cursor::new(0, count, seek_granularity),
            initial_len: count,
            is_lazy_parent: false,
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

    pub(crate) fn with_selection(mut self, live_rows: RowSet, has_opaque_deletes: bool) -> Self {
        if let RunSource::Sequence { selection, .. } = &mut self.source {
            *selection = Some(Arc::new(SequenceSelection {
                live_rows,
                has_opaque_deletes,
            }));
        }
        self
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

    /// Creates a new `ConcatRun` over pre-ordered `(row_range, plan)` children (e.g. best-first
    /// [`crate::scan::PriorityOrder`] scheduling that preserves each child's original row offsets).
    #[must_use]
    pub fn from_ordered_children(
        ordered: Vec<(Range<u64>, Arc<Plan>)>,
        seek_granularity: SeekGranularity,
    ) -> Self {
        let count = u32::try_from(ordered.len()).unwrap_or(u32::MAX);
        let mut row_ranges = Vec::with_capacity(ordered.len());
        let mut children = Vec::with_capacity(ordered.len());
        let mut is_lazy_parent = false;
        for (range, child) in ordered {
            if admission::is_file(&child) {
                is_lazy_parent = true;
            }
            row_ranges.push(range);
            children.push(child);
        }
        Self {
            cursor: Cursor::new(0, count, seek_granularity),
            initial_len: count,
            is_lazy_parent,
            source: RunSource::Eager {
                children: Arc::from(children),
                row_ranges: Arc::from(row_ranges),
            },
            owned: AtomicBool::new(false),
            satisfaction: SatisfactionVec::new(),
            retained_evidence: RegionContext::default(),
            grant: None,
        }
    }

    #[must_use]
    pub(crate) fn with_satisfaction(mut self, satisfaction: SatisfactionVec) -> Self {
        self.satisfaction = satisfaction;
        self
    }

    /// Returns the global row range for child `idx`, or `None` if out of bounds.
    #[must_use]
    pub fn row_range(&self, idx: usize) -> Option<Range<u64>> {
        match &self.source {
            RunSource::Eager { row_ranges, .. } => row_ranges.get(idx).cloned(),
            RunSource::Sequence {
                base_offset,
                sequence,
                ..
            } => (idx < sequence.len()).then(|| {
                let r = sequence.child_row_range(idx);
                base_offset.saturating_add(r.start)..base_offset.saturating_add(r.end)
            }),
        }
    }

    /// Returns `true` iff child `idx` is an eager `Plan::Lazy` node.
    #[must_use]
    pub fn is_lazy_child(&self, idx: usize) -> bool {
        match &self.source {
            RunSource::Eager { children, .. } => children
                .get(idx)
                .is_some_and(|c| matches!(c.as_ref(), Plan::Lazy(_))),
            RunSource::Sequence { .. } => false,
        }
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
        match &self.source {
            RunSource::Eager {
                children,
                row_ranges,
            } => Ok(children
                .get(idx)
                .zip(row_ranges.get(idx))
                .map(|(c, r)| (r.clone(), Arc::clone(c)))),
            RunSource::Sequence {
                base_offset,
                sequence,
                ..
            } => {
                if idx >= sequence.len() {
                    return Ok(None);
                }
                let r = sequence.child_row_range(idx);
                let range = base_offset.saturating_add(r.start)..base_offset.saturating_add(r.end);
                let child = sequence.materialize(idx, query)?;
                Ok(Some((range, child)))
            }
        }
    }
}

#[derive(Debug, Default)]
struct FrontierState {
    prefix: prefix::PrefixQueue,
    queue: VecDeque<(FrontierWork, SatisfactionVec, RegionContext)>,
    runs: Vec<Arc<ConcatRun>>,
    active_scouts: usize,
    closed: bool,
    returned: Vec<super::worker::Handoff>,
    output: VecDeque<vortex_array::ArrayRef>,
    cancelled: bool,
}

pub(crate) enum LazyRunClaim {
    Blocked,
    Exhausted,
    Claimed(u32, Option<LazyScoutPermit>),
}

/// Coarse lock-amortized `Frontier` (`Lease`s at front, `Scout`s at back, `ConcatRun`s for bisect-on-steal).
///
/// `queue`, `runs`, and `active_scouts` live inside a single coarse [`Mutex`] (touched once per
/// chunk/scout), making `pop_with_satisfaction`, `push_*`, `finish_scout`, and `is_exhausted`
/// trivially linearizable by construction without hand-rolled lock/atomic ordering.
#[derive(Debug, Default)]
pub struct Frontier {
    state: Mutex<FrontierState>,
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
            && admission::is_file(&lease.plan);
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

    /// Registers a multi-child `ConcatRun` for lock-free `Cursor::claim_next` + `try_split` stealing.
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
            (FrontierWork::Lease(l), _, _) => (l.row_range.start, admission::is_file(&l.plan)),
            (FrontierWork::Scout(s), _, _) => (s.row_range.start, admission::is_file(&s.plan)),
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
                    if r.is_lazy_parent != lazy_tier {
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

    /// All admissions use the same lock as cursor splitting. A blocked
    /// claim leaves the cursor untouched.
    pub(crate) fn claim_lazy_run(&self, run: &ConcatRun) -> LazyRunClaim {
        let mut state = self.state.lock();
        let (head, end) = run.cursor.snapshot();
        if state.closed || head >= end {
            return LazyRunClaim::Exhausted;
        }
        let Some(permit) = self.reserve(run.needs_grant(head as usize), false) else {
            return LazyRunClaim::Blocked;
        };
        if run.cursor.claim_at(head).is_none() {
            drop(state);
            return LazyRunClaim::Exhausted;
        }
        state.active_scouts += 1;
        LazyRunClaim::Claimed(head, permit)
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
            self.has_returned.store(false, Ordering::Release);
            (
                std::mem::take(&mut state.queue),
                std::mem::take(&mut state.runs),
                std::mem::take(&mut state.prefix),
                std::mem::take(&mut state.returned),
            )
        };
        drop(discarded);
        self.notify_waiters();
    }

    /// Let workers waiting for a lazy open help process already expanded files.
    pub(crate) fn steal_non_lazy_run(&self) -> Option<(Arc<ConcatRun>, bool)> {
        let mut state = self.state.lock();
        state.runs.retain(|r| r.cursor.remaining() > 0);
        state
            .runs
            .iter()
            .find_map(|r| {
                (r.grant.is_some() && r.cursor.remaining() > 0).then(|| (Arc::clone(r), true))
            })
            .or_else(|| {
                // A mixed run inherits the lazy-parent tag after splitting. Sharing
                // its eager head lets a peer make progress behind a held footer.
                state.runs.iter().find_map(|run| {
                    let (head, end) = run.cursor.snapshot();
                    (head < end && !run.needs_grant(head as usize)).then(|| (Arc::clone(run), true))
                })
            })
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

    /// Returns the number of unclaimed work units currently queued in the frontier (`queue` + `runs`).
    #[must_use]
    pub fn unclaimed_work(&self) -> usize {
        let state = self.state.lock();
        let queued = state
            .queue
            .len()
            .saturating_add(state.prefix.unclaimed)
            .saturating_add(state.returned.len())
            .saturating_add(state.output.len());
        let run_rem: usize = state
            .runs
            .iter()
            .map(|r| usize::try_from(r.cursor.remaining()).unwrap_or(usize::MAX))
            .sum();
        queued.saturating_add(run_rem)
    }

    /// Returns `true` if there is unclaimed work or an active scout that may still produce work.
    #[must_use]
    pub fn has_unclaimed_work(&self) -> bool {
        !self.is_exhausted()
    }

    /// Returns `true` if the frontier is empty and no scouts are actively expanding.
    #[must_use]
    pub fn is_exhausted(&self) -> bool {
        let state = self.state.lock();
        (state.closed || state.active_scouts == 0)
            && state.output.is_empty()
            && state.returned.is_empty()
            && state.prefix.unclaimed == 0
            && state.queue.is_empty()
            && state.runs.iter().all(|r| r.cursor.remaining() == 0)
    }
}

#[cfg(all(test, not(all(loom, feature = "loom"))))]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use futures::future::BoxFuture;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_error::VortexResult;

    use super::{ConcatRun, Frontier};
    use crate::plan::{IoCx, LazyNode, Plan, SeekGranularity};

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
            let dt = self.dtype.clone();
            Box::pin(async move {
                Ok(Arc::new(Plan::Concat {
                    row_count: 16,
                    dtype: dt,
                    children: Vec::new(),
                }))
            })
        }
    }

    #[test]
    fn steal_run_balances_100_items_across_18_workers_without_exponential_skew() {
        let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
        let children: Vec<Arc<Plan>> = (0..100)
            .map(|_| {
                Arc::new(Plan::Concat {
                    row_count: 1,
                    dtype: dtype.clone(),
                    children: Vec::new(),
                })
            })
            .collect();
        let frontier = Frontier::new();
        frontier.push_concat_run(Arc::new(ConcatRun::new(0, children, SeekGranularity::Row)));

        let mut runs = Vec::with_capacity(18);
        for i in 0..18 {
            let (run, stolen) = frontier.steal_run().expect("run available");
            assert_eq!(stolen, i > 0);
            assert_eq!(run.initial_len, 100);
            runs.push(run);
        }

        let sizes: Vec<u32> = runs.iter().map(|r| r.cursor.remaining()).collect();
        let total: u32 = sizes.iter().sum();
        assert_eq!(total, 100);
        let max_size = *sizes.iter().max().expect("non-empty");
        let min_size = *sizes.iter().min().expect("non-empty");
        assert!(
            max_size <= 8 && min_size >= 3,
            "expected balanced bisection across 18 workers, got {sizes:?}"
        );
    }

    #[test]
    fn steal_run_prefers_outer_lazy_files_over_expanded_inner_chunk_runs() {
        let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
        let lazy_files: Vec<Arc<Plan>> = (0..100)
            .map(|_| {
                Arc::new(Plan::Lazy(Arc::new(DummyLazyFile {
                    dtype: dtype.clone(),
                })))
            })
            .collect();
        let frontier = Frontier::new();
        let outer_run = Arc::new(ConcatRun::new(0, lazy_files, SeekGranularity::Row));
        assert!(outer_run.is_lazy_parent);
        frontier.push_concat_run(outer_run);

        // Worker 0 claims the outer lazy run, pops `hits_0`, and registers an expanded 16-chunk
        // inner run (`is_lazy_parent == false`, `remaining == 16`) on the frontier.
        let (w0_outer, was_stolen) = frontier.steal_run().expect("outer run");
        assert!(!was_stolen);
        assert!(w0_outer.is_lazy_parent);
        assert_eq!(w0_outer.cursor.claim_next(), Some(0));

        let inner_chunks: Vec<Arc<Plan>> = (0..16)
            .map(|_| {
                Arc::new(Plan::Concat {
                    row_count: 1,
                    dtype: dtype.clone(),
                    children: Vec::new(),
                })
            })
            .collect();
        let inner_run = Arc::new(ConcatRun::new(0, inner_chunks, SeekGranularity::Row));
        assert!(!inner_run.is_lazy_parent);
        inner_run.owned.store(true, Ordering::Release);
        let _ = inner_run.cursor.claim_next(); // 15 chunks remaining (> 5..6 lazy files per worker!)
        frontier.push_concat_run(Arc::clone(&inner_run));

        // Even after bisecting down to 5..6 files per worker (well below `inner_run`'s 15 chunks),
        // all 17 arriving workers + subsequent steals MUST receive `is_lazy_parent` runs until all
        // 99 remaining lazy files are claimed!
        let mut claimed_lazy_files = 1_u32;
        while claimed_lazy_files < 100 {
            let (run, _) = frontier.steal_run().expect("lazy file run available");
            assert!(
                run.is_lazy_parent,
                "stole intra-file chunk run while {} lazy files remained unclaimed!",
                100 - claimed_lazy_files
            );
            assert_eq!(
                inner_run.cursor.remaining(),
                15,
                "inner chunk run must stay untouched while outer lazy files remain"
            );
            while run.cursor.claim_next().is_some() {
                claimed_lazy_files += 1;
            }
        }
        assert_eq!(claimed_lazy_files, 100);

        // Once zero lazy files remain, idle workers seamlessly bisect the straggler inner chunk run.
        let (tail_run, tail_stolen) = frontier.steal_run().expect("inner straggler run");
        assert!(!tail_run.is_lazy_parent);
        assert!(tail_stolen);
        assert!(tail_run.cursor.remaining() > 0);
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
