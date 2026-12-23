//! Pending subtrees, discovery guards and bisectable partition runs.

mod discovery;
mod expansion_permits;
mod ordered_reduction;
mod subtree;
pub(crate) use discovery::DiscoveryResult;
pub(super) use ordered_reduction::WorkerReductionPhase;
mod row_placement;
pub(crate) use row_placement::RowPlacement;
mod prefix;
#[cfg(test)]
mod properties;
mod run;
mod run_source;
pub(crate) use expansion_permits::ExpansionPermit;
pub(in crate::scan) use prefix::PrefixWork;
pub use run::PartitionRun;
pub(crate) use subtree::{SourcePosition, SubtreeContext};

use std::borrow::Cow;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use arc_swap::ArcSwapOption;
use parking_lot::Mutex;
use smallvec::SmallVec;
use vortex_error::VortexResult;
use vortex_mask::Mask;

use super::compute::OutputBatch;
use super::driver::{SubtreeRank, SubtreeRanking};
use super::planner::traversal::SubtreeStep;
use crate::plan::{ConjunctSatisfaction, Plan, RowSet, SeekGranularity, ZoneBounds, ZoneSource};
use crate::sync::{WaitQueue, Waiter};

/// Inline-allocated per-conjunct satisfaction vector (`0` heap allocs for `<= 8` conjuncts on `None`/`All`).
pub type SatisfactionBySlot = SmallVec<[ConjunctSatisfaction; 8]>;

/// Each descendant tracks which generation it has applied to its own rows.
/// The physical partition and proof vector span all descendants, including
/// runs stolen by other workers. Both expire with the last descendant.
#[derive(Clone, Debug)]
pub(crate) struct ZoneRecheck {
    pub(super) zones: Arc<SharedZoneEvidence>,
    pub(super) evaluated_dyn_gens: SmallVec<[u64; 4]>,
}

#[derive(Debug)]
pub(super) struct SharedZoneEvidence {
    pub(super) source: Arc<dyn ZoneSource>,
    pub(super) bounds: ZoneBounds,
    pub(super) zone_base_row_offset: u64,
    pub(super) falsified: ArcSwapOption<(SmallVec<[u64; 4]>, Mask)>,
}

impl ZoneRecheck {
    pub(super) fn new(
        source: Arc<dyn ZoneSource>,
        bounds: ZoneBounds,
        zone_base_row_offset: u64,
        evaluated_dyn_gens: SmallVec<[u64; 4]>,
    ) -> Self {
        Self {
            zones: Arc::new(SharedZoneEvidence {
                source,
                bounds,
                zone_base_row_offset,
                falsified: ArcSwapOption::empty(),
            }),
            evaluated_dyn_gens,
        }
    }
}

/// A terminal payload with physical live rows and inherited subtree facts.
#[derive(Clone, Debug)]
pub struct Morsel {
    pub live_rows: RowSet,
    pub plan: Arc<Plan>,
    pub(crate) subtree_context: SubtreeContext,
    pub(crate) has_opaque_deletes: bool,
}

impl Morsel {
    #[cfg(test)]
    /// Creates a new [`Morsel`] with no retained outer evidence.
    #[inline]
    #[must_use]
    pub fn new(physical_row_range: Range<u64>, live_rows: RowSet, plan: Arc<Plan>) -> Self {
        Self {
            live_rows,
            plan,
            subtree_context: SubtreeContext {
                row_placement: RowPlacement::Root {
                    physical_span: crate::plan::RowSpan::new(physical_row_range),
                    reverse_root_span: None,
                },
                ..Default::default()
            },
            has_opaque_deletes: false,
        }
    }

    /// Positions in delivery order. Live rows are always physical ordinals.
    #[must_use]
    #[allow(clippy::expect_used)]
    pub fn delivery_row_range(&self) -> Range<u64> {
        self.subtree_context
            .row_placement
            .delivery_row_range()
            .expect("terminal morsels have a verified placement")
    }

    #[allow(clippy::expect_used)]
    pub(crate) fn physical_row_range(&self) -> Range<u64> {
        self.subtree_context
            .row_placement
            .physical_row_range()
            .expect("terminal morsels have a verified placement")
    }
}

/// A selected subtree remains position-dependent even if every row survived.
/// Earlier folds, opaque masks and partial proofs still belong to its owner.
#[derive(Debug)]
pub(crate) struct SubtreeSelection {
    pub live_rows: RowSet,
    pub has_opaque_deletes: bool,
}

#[derive(Debug)]
pub(crate) struct PendingSubtree {
    /// Provisional capacity for this open. Never inherited by children.
    pub pending_expansion_permit: Option<Arc<ExpansionPermit>>,
    pub plan: Arc<Plan>,
    pub subtree_context: SubtreeContext,
    pub satisfaction_by_slot: SatisfactionBySlot,
    pub selection: Option<SubtreeSelection>,
    pub cache: Option<super::compute::ResultCacheCandidate>,
}

impl PendingSubtree {
    pub(crate) fn whole(
        plan: Arc<Plan>,
        satisfaction_by_slot: SatisfactionBySlot,
        subtree_context: SubtreeContext,
    ) -> Self {
        Self {
            plan,
            subtree_context,
            satisfaction_by_slot,
            pending_expansion_permit: None,
            selection: None,
            cache: None,
        }
    }

    pub(crate) fn needs_expansion_permit(&self) -> bool {
        !self.admitted() && self.plan.needs_expansion_permit()
    }

    fn admitted(&self) -> bool {
        self.pending_expansion_permit.is_some()
            || self.subtree_context.resources.expansion_permit.is_some()
    }

    /// Commit a provisional permit only to an independent expansion.
    /// A container may release its own permit, never an ancestor's.
    pub(super) fn expanded(&mut self, scope: crate::plan::ExpansionScope) {
        if let Some(expansion_permit) = self.pending_expansion_permit.take()
            && scope == crate::plan::ExpansionScope::Independent
        {
            debug_assert!(self.subtree_context.resources.expansion_permit.is_none());
            self.subtree_context.resources.expansion_permit = Some(expansion_permit);
        }
    }

    pub(crate) fn rows(&self, physical_rows: u64) -> Cow<'_, RowSet> {
        match &self.selection {
            Some(selected) => Cow::Borrowed(&selected.live_rows),
            None => Cow::Owned(RowSet::from_range(0..physical_rows)),
        }
    }

    /// A residual with earlier folds or partial proofs is addressable
    /// even if the row count did not change.
    pub(crate) fn restrict(&mut self, rows: RowSet, physical_rows: u64) {
        if let Some(selection) = &mut self.selection {
            selection.live_rows = rows;
        } else if rows.len() != physical_rows
            || !self
                .subtree_context
                .residual_aggregate_rows
                .uses_common_selection()
            || self
                .satisfaction_by_slot
                .iter()
                .any(|s| matches!(s, ConjunctSatisfaction::Partial(_)))
        {
            self.selection = Some(SubtreeSelection {
                live_rows: rows,
                has_opaque_deletes: false,
            });
        }
    }

    pub(crate) fn into_morsel(self) -> VortexResult<(Morsel, SatisfactionBySlot)> {
        // Only terminal, addressable work can create a physical mask. Keep
        // the dictionary-specific diagnostic even when placement is pending.
        let operation = if matches!(self.plan.as_ref(), Plan::Dict { .. }) {
            "dictionary codes"
        } else {
            "terminal morsel"
        };
        let count = self.plan.require_exact_physical_rows(operation)?;
        self.subtree_context
            .row_placement
            .require_physical_row_range()?;
        debug_assert!(self.pending_expansion_permit.is_none());
        let SubtreeSelection {
            live_rows: rows,
            has_opaque_deletes,
        } = self.selection.unwrap_or_else(|| SubtreeSelection {
            live_rows: RowSet::from_range(0..count),
            has_opaque_deletes: false,
        });
        Ok((
            Morsel {
                live_rows: rows,
                plan: self.plan,
                subtree_context: self.subtree_context,
                has_opaque_deletes,
            },
            self.satisfaction_by_slot,
        ))
    }
}

/// The non-cloneable right to publish descendants follows pending work
/// through handoff. A returned slot must never keep its frontier alive.
#[derive(Debug)]
#[must_use]
pub(crate) struct DiscoveryGuard(std::sync::Weak<Frontier>);

impl Drop for DiscoveryGuard {
    fn drop(&mut self) {
        if let Some(frontier) = self.0.upgrade() {
            let last = {
                let mut state = frontier.state.lock();
                debug_assert_ne!(state.active_discoveries, 0);
                state.active_discoveries -= 1;
                // Runs announce availability directly. The publisher of a
                // queued subtree owns its wake through the end of its turn.
                // Ordered prefix and deferred opens have separate gates.
                state.active_discoveries == 0
                    && (state.prefix.unclaimed != 0
                        || !state.open_retries.is_empty()
                        || state.is_exhausted())
            };
            if last {
                frontier.notify_waiters();
            }
        }
    }
}

#[derive(Debug)]
pub(in crate::scan) struct QueuedSubtree {
    needs_expansion_permit: bool,
    rank: Option<SubtreeRank>,
    pub(in crate::scan) subtree: PendingSubtree,
    step: SubtreeStep,
}

#[derive(Debug, Default)]
struct FrontierState {
    reduction_owner: ordered_reduction::OrderedReductionOwner,
    prefix: prefix::PrefixQueue,
    discovery: discovery::DiscoveryQueue,
    queued_subtrees: VecDeque<QueuedSubtree>,
    // Failed speculation owns no expansion permit. Successful subtrees and existing
    // partition runs must be able to satisfy demand before a retry.
    open_retries: VecDeque<QueuedSubtree>,
    runs: Vec<Arc<PartitionRun>>,
    active_discoveries: usize,
    closed: bool,
    returned: Vec<super::worker::WorkerHandoff>,
    output: VecDeque<OutputBatch>,
    cancelled: bool,
}

#[repr(align(64))]
#[derive(Debug, Default)]
struct PaddedAtomicUsize(AtomicUsize);

impl FrontierState {
    fn unclaimed_work(&self) -> usize {
        let queued = self.queued_subtrees.len() as u128
            + self.open_retries.len() as u128
            + self.prefix.unclaimed
            + self.discovery.unclaimed()
            + self.returned.len() as u128
            + self.output.len() as u128
            + u128::from(self.reduction_owner.needs_driver());
        let queued = usize::try_from(queued).unwrap_or(usize::MAX);
        self.runs.iter().fold(queued, |count, run| {
            count.saturating_add(run.cursor.remaining())
        })
    }

    fn is_exhausted(&self) -> bool {
        (self.closed || self.active_discoveries == 0)
            && !self.reduction_owner.needs_driver()
            && self.output.is_empty()
            && self.returned.is_empty()
            && self.prefix.unclaimed == 0
            && self.discovery.unclaimed() == 0
            && self.queued_subtrees.is_empty()
            && self.open_retries.is_empty()
            && self.runs.iter().all(|r| r.cursor.remaining() == 0)
    }
}

/// The output contract fixes run admission once, for root and descendants.
/// All ordered delivery draws from one shared head. No retiring worker
/// can strand a required cursor behind a later, backpressured tail.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum TraversalMode {
    #[default]
    Independent,
    OrderedReduction,
    OrderedOutput,
}

/// Claims and publication share the same lock as exhaustion checks.
#[derive(Debug, Default)]
pub struct Frontier {
    traversal_mode: TraversalMode,
    state: Mutex<FrontierState>,
    has_discovery: AtomicBool,
    waiters: WaitQueue,
    expansion_permits: Arc<expansion_permits::ExpansionPermitPool>,
    has_returned: AtomicBool,
    has_output: AtomicBool,
    has_runs: AtomicBool,
    unclaimed_hint: PaddedAtomicUsize,
}

impl Frontier {
    #[cfg(test)]
    /// Creates an empty `Frontier`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub(super) fn for_output(
        output: &super::driver::OutputControl,
        sequential: bool,
        max_expansion_permits_per_scan: usize,
    ) -> Self {
        let traversal_mode = if output.order_buffer().is_some() {
            TraversalMode::OrderedOutput
        } else if sequential {
            TraversalMode::OrderedReduction
        } else {
            TraversalMode::Independent
        };
        let frontier = Self {
            traversal_mode,
            ..Self::default()
        };
        frontier.set_max_expansion_permits_per_scan(max_expansion_permits_per_scan);
        frontier
    }

    pub(crate) fn uses_prefix(&self) -> bool {
        self.traversal_mode == TraversalMode::OrderedOutput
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

    /// The first peer signalled at publication may have retired, or
    /// already be waiting for compute. Cover any unclaimed child before
    /// its publisher yields control. Never wake while holding state.
    pub(super) fn finish_publication(&self) {
        let pending = {
            let state = self.state.lock();
            !state.queued_subtrees.is_empty()
                || state.prefix.has_head()
                || (!state.open_retries.is_empty()
                    && state.runs.iter().all(|run| run.cursor.remaining() == 0))
        };
        if pending {
            self.notify_waiters();
        }
    }

    pub(crate) fn publish(&self, subtree: PendingSubtree, order: Option<&SubtreeRanking>) {
        let step = SubtreeStep::for_publication(
            &subtree.plan,
            !subtree.subtree_context.zone_rechecks.is_empty(),
        );
        self.enqueue_subtree(subtree, step, order);
    }

    pub(crate) fn retry_metadata_load(&self, mut subtree: PendingSubtree) {
        subtree.pending_expansion_permit = None;
        self.enqueue_subtree(subtree, SubtreeStep::RetryOpen, None);
    }

    fn enqueue_subtree(
        &self,
        subtree: PendingSubtree,
        step: SubtreeStep,
        order: Option<&SubtreeRanking>,
    ) {
        // Score resident metadata before acquiring the lock. Preserve expansion permit
        // precedence even when the best file has no estimate.
        let rank = order.map(|po| po.rank(&subtree.plan));
        let needs_expansion_permit = subtree.needs_expansion_permit();
        let mut state = self.state.lock();
        if state.closed {
            return;
        }
        // A live expansion permit must never wait behind a subtree needing that expansion permit.
        // When several permits are live, prefer completed opens to retries.
        let admitted = subtree.admitted();
        let selected = subtree.selection.is_some()
            && (self.max_expansion_permits_per_scan() == usize::MAX || !needs_expansion_permit);
        let entry = QueuedSubtree {
            rank,
            step,
            subtree,
            needs_expansion_permit,
        };
        if self.uses_prefix() {
            state.prefix.offer_ready(entry);
        } else if step == SubtreeStep::RetryOpen {
            state.open_retries.push_back(entry);
        } else if selected {
            state.queued_subtrees.push_front(entry);
        } else if let (Some(order), Some(rank)) = (order, &entry.rank) {
            // Only compete with immediately eligible completions. Never
            // wait for a better estimate or overtake a required morsel.
            let index = if admitted {
                state
                    .queued_subtrees
                    .iter()
                    .take(SubtreeRanking::WINDOW)
                    .take_while(|other| {
                        !other.needs_expansion_permit
                            && other
                                .rank
                                .as_ref()
                                .is_none_or(|k| order.compare(k, rank).is_le())
                    })
                    .count()
            } else {
                state.queued_subtrees.len()
                    - state
                        .queued_subtrees
                        .iter()
                        .rev()
                        .take(SubtreeRanking::WINDOW)
                        .take_while(|other| {
                            !other.subtree.admitted()
                                && other
                                    .rank
                                    .as_ref()
                                    .is_some_and(|k| order.compare(k, rank).is_gt())
                        })
                        .count()
            };
            state.queued_subtrees.insert(index, entry);
        } else if admitted {
            state.queued_subtrees.push_front(entry);
        } else {
            state.queued_subtrees.push_back(entry);
        }
        self.sync_unclaimed_hint(&state);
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
        if self.traversal_mode == TraversalMode::Independent && run.may_need_expansion_permit() {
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

    /// Registers a multi-child `PartitionRun` for `Cursor::claim_next` + `try_bisect` stealing.
    pub fn push_partition_run(&self, run: Arc<PartitionRun>) {
        let mut state = self.state.lock();
        if state.closed {
            return;
        }
        if self.uses_prefix() {
            state.prefix.offer_run(run);
            self.sync_unclaimed_hint(&state);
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
        self.has_runs.store(true, Ordering::Release);
        self.sync_unclaimed_hint(&state);
        drop(state);
        let _ = self.waiters.notify_all();
    }

    /// Atomically checks `predicate(delivery_row_start, step)` on the front item of `queue`
    /// under a single mutex acquisition and pops it if `predicate` returns `true`.
    pub(super) fn pop_front_if(
        self: &Arc<Self>,
        predicate: impl FnOnce(u64, SubtreeStep) -> bool,
    ) -> Option<(PendingSubtree, DiscoveryGuard)> {
        let mut state = self.state.lock();
        let queue = if state.queued_subtrees.is_empty() {
            if state.open_retries.is_empty()
                || state.runs.iter().any(|run| run.cursor.remaining() != 0)
            {
                return None;
            }
            &mut state.open_retries
        } else {
            &mut state.queued_subtrees
        };
        let queued_subtree = queue.front()?;
        if !predicate(
            queued_subtree
                .subtree
                .subtree_context
                .row_placement
                .delivery_row_range()
                .map_or(0, |range| range.start),
            queued_subtree.step,
        ) {
            return None;
        }
        let pending_expansion_permit =
            self.try_acquire_expansion_permit(queued_subtree.needs_expansion_permit, false)?;
        let mut subtree = queue.pop_front()?.subtree;
        if let Some(expansion_permit) = pending_expansion_permit {
            subtree.pending_expansion_permit = Some(expansion_permit);
        }
        self.sync_unclaimed_hint(&state);
        Some((subtree, self.discovery_guard(&mut state)))
    }

    pub(crate) fn begin_child(
        self: &Arc<Self>,
        run: &PartitionRun,
        ordinal: usize,
    ) -> Option<(Option<Arc<ExpansionPermit>>, DiscoveryGuard)> {
        let mut state = self.state.lock();
        let expansion_permit = self.try_acquire_expansion_permit(
            self.traversal_mode == TraversalMode::OrderedReduction
                && run.needs_expansion_permit(ordinal),
            false,
        )?;
        Some((expansion_permit, self.discovery_guard(&mut state)))
    }

    pub(super) fn publishing(self: &Arc<Self>) -> DiscoveryGuard {
        self.discovery_guard(&mut self.state.lock())
    }

    fn discovery_guard(self: &Arc<Self>, state: &mut FrontierState) -> DiscoveryGuard {
        state.active_discoveries += 1;
        DiscoveryGuard(Arc::downgrade(self))
    }

    /// Claims an unowned `PartitionRun` first, or bisect-steals the owned `PartitionRun` with the
    /// maximum remaining items (`>= 2`), strictly preferring outer runs that may open files
    /// over already-open intra-file chunk runs so multi-file scans preserve per-worker file
    /// locality (`GroupValuesBytesView`) until the end-of-table tail!
    /// Unordered discovery has a separate queue and never participates in stealing.
    /// Returns `(PartitionRun, was_stolen)`.
    #[must_use]
    pub fn steal_run(&self) -> Option<(Arc<PartitionRun>, bool)> {
        let mut state = self.state.lock();
        state.runs.retain(|r| r.cursor.remaining() > 0);
        let result = Self::try_steal_tier(&mut state.runs, true)
            .or_else(|| Self::try_steal_tier(&mut state.runs, false));
        self.has_runs
            .store(!state.runs.is_empty(), Ordering::Release);
        self.sync_unclaimed_hint(&state);
        result
    }

    /// Returns `true` when `state.runs` contains an unowned run or a bisectable run
    /// (`remaining >= 2`) that an idle worker should claim/bisect before stealing
    /// individual morsels from peer deques.
    pub(crate) fn has_bisectable_run(&self) -> bool {
        if !self.has_runs.load(Ordering::Acquire) {
            return false;
        }
        let state = self.state.lock();
        let mut any_remaining = false;
        for r in &state.runs {
            let rem = r.cursor.remaining();
            if rem > 0 {
                any_remaining = true;
                if !r.owned.load(Ordering::Relaxed)
                    || (rem >= 2
                        && !r.ranked()
                        && r.cursor.granularity() != SeekGranularity::RowGroup)
                {
                    return true;
                }
            }
        }
        if !any_remaining {
            self.has_runs.store(false, Ordering::Release);
        }
        false
    }

    fn try_steal_tier(
        runs: &mut Vec<Arc<PartitionRun>>,
        lazy_tier: bool,
    ) -> Option<(Arc<PartitionRun>, bool)> {
        for run in runs.iter() {
            if run.may_need_expansion_permit == lazy_tier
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
                    if r.may_need_expansion_permit != lazy_tier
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
            if let Some(stolen_cursor) = run.cursor.try_bisect() {
                let stolen_run = Arc::new(run.with_cursor(stolen_cursor));
                runs.push(Arc::clone(&stolen_run));
                return Some((stolen_run, true));
            }
            runs.retain(|r| r.cursor.remaining() > 0);
        }

        runs.iter()
            .find(|r| r.may_need_expansion_permit == lazy_tier && r.cursor.remaining() > 0)
            .map(|r| (Arc::clone(r), r.owned.swap(true, Ordering::AcqRel)))
    }

    pub(super) fn return_output(&self, batches: &mut VecDeque<OutputBatch>) {
        let mut state = self.state.lock();
        if !state.cancelled {
            state.output.append(batches);
            self.has_output.store(true, Ordering::Release);
            self.sync_unclaimed_hint(&state);
            drop(state);
            self.notify_waiters();
        }
    }

    /// Publish an output batch (typically the unsliced tail of a large batch)
    /// to the shared queue so idle peer workers can claim slices immediately.
    pub(super) fn share_output(&self, batch: OutputBatch) {
        if batch.is_empty() {
            return;
        }
        let mut state = self.state.lock();
        if !state.cancelled {
            state.output.push_back(batch);
            self.has_output.store(true, Ordering::Release);
            self.sync_unclaimed_hint(&state);
            drop(state);
            self.notify_waiters();
        }
    }

    pub(super) fn take_output(&self) -> Option<OutputBatch> {
        if !self.has_output.load(Ordering::Acquire) {
            return None;
        }
        let mut state = self.state.lock();
        let next = loop {
            let Some(front) = state.output.front_mut() else {
                break None;
            };
            if let Some(prefix) = front.take_prefix() {
                if prefix.is_empty() {
                    continue;
                }
                break Some(prefix);
            }
            let whole = state.output.pop_front()?;
            if whole.is_empty() {
                continue;
            }
            break Some(whole);
        };
        self.has_output
            .store(!state.output.is_empty(), Ordering::Release);
        self.sync_unclaimed_hint(&state);
        let drained = next.is_some() && state.is_exhausted();
        drop(state);
        if drained {
            self.notify_waiters();
        }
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

    pub(super) fn return_pending(&self, pending: super::worker::WorkerHandoff) {
        let mut state = self.state.lock();
        if !state.closed {
            state.returned.push(pending);
            self.has_returned.store(true, Ordering::Release);
            self.sync_unclaimed_hint(&state);
        }
    }

    pub(super) fn take_pending(&self) -> Option<super::worker::WorkerHandoff> {
        if !self.has_returned.load(Ordering::Acquire) {
            return None;
        }
        let mut state = self.state.lock();
        let pending = state.returned.pop();
        self.has_returned
            .store(!state.returned.is_empty(), Ordering::Release);
        self.sync_unclaimed_hint(&state);
        let drained = pending.is_some() && state.is_exhausted();
        drop(state);
        if drained {
            self.notify_waiters();
        }
        pending
    }

    /// Discard queued references before waking peers. Expansion permit destructors
    /// can wake host executors and must run outside the queue lock.
    pub(crate) fn close(&self) {
        let (reduction_owner, discarded) = {
            let mut state = self.state.lock();
            if state.closed {
                return;
            }
            state.closed = true;
            self.has_discovery.store(false, Ordering::Release);
            self.has_returned.store(false, Ordering::Release);
            self.has_runs.store(false, Ordering::Release);
            self.unclaimed_hint.0.store(0, Ordering::Release);
            (
                std::mem::take(&mut state.reduction_owner),
                (
                    std::mem::take(&mut state.queued_subtrees),
                    std::mem::take(&mut state.open_retries),
                    std::mem::take(&mut state.runs),
                    std::mem::take(&mut state.discovery),
                    std::mem::take(&mut state.prefix),
                    std::mem::take(&mut state.returned),
                ),
            )
        };
        reduction_owner.wake_peers();
        drop(discarded);
        self.notify_waiters();
    }

    #[inline]
    fn sync_unclaimed_hint(&self, state: &FrontierState) {
        self.unclaimed_hint
            .0
            .store(state.unclaimed_work(), Ordering::Relaxed);
    }

    /// Coarse lock-free advisory estimate of unclaimed work on the frontier.
    #[inline]
    #[must_use]
    pub(crate) fn unclaimed_work_hint(&self) -> usize {
        self.unclaimed_hint.0.load(Ordering::Relaxed)
    }

    /// Queued work estimate, saturating at `usize::MAX` across multiple virtual
    /// directories. The queues themselves retain their full claim counts.
    #[must_use]
    pub fn unclaimed_work(&self) -> usize {
        let state = self.state.lock();
        let total = state.unclaimed_work();
        self.unclaimed_hint.0.store(total, Ordering::Relaxed);
        total
    }

    /// Returns `true` if there is unclaimed work or an active discovery operation that may still publish work.
    #[must_use]
    pub fn has_unclaimed_work(&self) -> bool {
        !self.is_exhausted()
    }

    /// An empty frontier is exhausted once discovery has finished or input is closed.
    #[must_use]
    pub fn is_exhausted(&self) -> bool {
        self.state.lock().is_exhausted()
    }
}

#[cfg(all(test, not(all(loom, feature = "loom"))))]
mod tests {
    use std::sync::Arc;
    use std::task::Waker;

    use futures::future::BoxFuture;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_error::VortexResult;

    use super::{
        DiscoveryResult, Frontier, PartitionRun, PendingSubtree, RowPlacement, SubtreeContext,
        SubtreeRanking, SubtreeSelection,
    };
    use crate::plan::{
        ConstantLeaf, IoContext, LazyNode, MetadataRequest, Plan, RowSet, SeekGranularity, root,
    };
    use vortex_array::scalar::Scalar;

    fn run(children: Vec<Arc<Plan>>, granularity: SeekGranularity) -> Arc<PartitionRun> {
        let plan = Plan::from_partitions(children[0].dtype().clone(), children);
        let Plan::Concat(sequence) = plan.as_ref() else {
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
        fn metadata_query(&self, _: &MetadataRequest, _: Option<usize>) -> Option<Scalar> {
            self.score.clone()
        }

        fn row_domain(&self) -> crate::RowDomain {
            crate::RowDomain::Estimated(16)
        }

        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn expand<'a>(
            &'a self,
            _request: &'a crate::format::ExpansionRequest,
            _io: &'a mut IoContext<'_>,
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
        let order = SubtreeRanking::descending(root().bind(&dtype)?);
        for cap in [usize::MAX, 5] {
            let frontier = Arc::new(Frontier::new());
            frontier.set_max_expansion_permits_per_scan(cap);
            frontier.publish(
                PendingSubtree {
                    plan: ConstantLeaf::new(Scalar::from(1_i32), 1).into_plan(),
                    subtree_context: SubtreeContext {
                        row_placement: RowPlacement::root(
                            0,
                            crate::plan::RowDomain::Exact(1),
                            false,
                        ),
                        ..Default::default()
                    },
                    satisfaction_by_slot: Default::default(),
                    cache: None,
                    pending_expansion_permit: None,
                    selection: Some(SubtreeSelection {
                        live_rows: RowSet::from_range(0..1),
                        has_opaque_deletes: false,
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
                let subtree_context = SubtreeContext {
                    row_placement: RowPlacement::root(
                        start,
                        crate::plan::RowDomain::Exact(16),
                        false,
                    ),
                    resources: super::subtree::SubtreeResources {
                        expansion_permit: frontier
                            .try_acquire_expansion_permit(true, false)
                            .unwrap(),
                        ..Default::default()
                    },
                    ..Default::default()
                };
                frontier.publish(
                    PendingSubtree::whole(plan, Default::default(), subtree_context),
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
                let (subtree, _discovery_guard) = frontier.pop_front_if(|_, _| true).unwrap();
                assert_eq!(
                    subtree
                        .subtree_context
                        .row_placement
                        .delivery_row_range()
                        .unwrap()
                        .start,
                    start
                );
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
        let Plan::Concat(sequence) = plan.as_ref() else {
            panic!("expected partitions")
        };
        let forward = PartitionRun::from_sequence(11, sequence, false, SeekGranularity::Row);
        let reverse = PartitionRun::from_sequence(11, sequence, true, SeekGranularity::Row);
        let crate::plan::PartitionSequence::Stored(children) = sequence else {
            panic!("expected stored partitions")
        };
        assert_eq!(Arc::strong_count(&children[2]), 1);
        assert_eq!(forward.delivery_range_hint(2), Some(13..18));
        for (index, expected) in [11..16, 16..16, 16..18].into_iter().enumerate() {
            let (range, child) = reverse.materialize_child(index, None).unwrap().unwrap();
            assert_eq!(range, Some(expected));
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
        let Plan::Concat(sequence) = plan.as_ref() else {
            panic!("expected sequence")
        };
        let (run, covered) = PartitionRun::from_sequence(100, sequence, true, SeekGranularity::Row)
            .with_selection(RowSet::from_indices(vec![4, 66]).unwrap(), true)
            .unwrap();
        // The retained physical children are 3..13 and 63..68 in a 75-row parent.
        assert_eq!(covered, 107..172);
        let tail = run.with_cursor(run.cursor.try_bisect().unwrap());
        let first = run.cursor.claim_next().unwrap();
        let last = tail.cursor.claim_next().unwrap();
        assert_eq!(run.delivery_range_hint(first), Some(107..112));
        assert_eq!(run.gap_after(first), Some(112..162));
        assert_eq!(tail.delivery_range_hint(last), Some(162..172));
        assert_eq!(tail.gap_after(last), None);
        for (child, span, rows) in [
            (run.child(first).unwrap(), 63..68, 3..4),
            (tail.child(last).unwrap(), 3..13, 1..2),
        ] {
            assert_eq!(child.parent_row_span.unwrap().parent_row_range(), span);
            let selection = child
                .selection(&mut Default::default(), &mut Default::default())
                .unwrap()
                .unwrap();
            assert_eq!(selection.live_rows, RowSet::from_range(rows));
            assert!(selection.has_opaque_deletes);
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
            assert_eq!(run.ordinal_count, 100);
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
        frontier.set_max_expansion_permits_per_scan(2);
        frontier.push_discovery(run(children, SeekGranularity::Row));
        let DiscoveryResult::Child(_, 0, held, discovery_guard) = frontier.discover(true) else {
            panic!("first file")
        };
        drop(discovery_guard);
        for next in 1..100 {
            assert!(frontier.steal_run().is_none());
            let DiscoveryResult::Child(_, index, _expansion_permit, discovery_guard) =
                frontier.discover(true)
            else {
                panic!("next file")
            };
            assert_eq!(index, next);
            if next < 99 {
                assert!(matches!(frontier.discover(true), DiscoveryResult::Blocked));
            }
            drop(discovery_guard);
        }
        drop(held);
        assert!(frontier.is_exhausted());
        assert_eq!(frontier.expansion_permit_counts(), (0, 2));
    }

    #[test]
    fn publication_covers_ordered_and_deferred_heads_while_another_discovery_stalls() {
        for ordered in [false, true] {
            let frontier = Arc::new(Frontier {
                traversal_mode: if ordered {
                    super::TraversalMode::OrderedOutput
                } else {
                    super::TraversalMode::Independent
                },
                ..Default::default()
            });
            let _stalled = frontier.publishing();
            let wait = frontier.waiter_at(frontier.epoch());
            let mut peer = wait.register_scoped(Waker::noop().clone()).unwrap();
            let mut selected = wait.register_scoped(Waker::noop().clone()).unwrap();
            let subtree = PendingSubtree::whole(
                ConstantLeaf::new(Scalar::from(0_i32), 1).into_plan(),
                Default::default(),
                SubtreeContext::default(),
            );
            if ordered {
                frontier.publish(subtree, None);
            } else {
                frontier.retry_metadata_load(subtree);
            }
            assert!(selected.take_notification());
            frontier.finish_publication();
            assert!(peer.take_notification());
            if ordered {
                assert!(frontier.take_prefix(|_, _, _| Some(0)).is_some());
            } else {
                assert!(frontier.pop_front_if(|_, _| true).is_some());
            }
        }
    }

    #[test]
    fn discovery_notifies_only_after_the_last_run_claim_retires() {
        let chunk = ConstantLeaf::new(Scalar::from(0_i32), 1).into_plan();
        let frontier = Arc::new(Frontier::new());
        let partitions = run(vec![chunk.clone(); 2], SeekGranularity::RowGroup);
        frontier.push_partition_run(Arc::clone(&partitions));
        let wait = frontier.waiter_at(frontier.epoch());
        for ordinal in 0..2 {
            let (_, guard) = frontier.begin_child(&partitions, ordinal).unwrap();
            assert_eq!(partitions.cursor.claim_next(), Some(ordinal));
            assert!(!wait.has_advanced());
            drop(guard);
        }
        assert!(wait.has_advanced());
        assert!(frontier.is_exhausted());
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
