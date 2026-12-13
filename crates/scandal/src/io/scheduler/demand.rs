//! Per-stripe `StripeDemand` state machine, ordered seed index, and bidirectional range coalescing.

#[cfg(test)]
mod properties;

use crate::io::read_batch::unclaimed::Extent;
use std::collections::{BTreeSet, VecDeque};
use std::ops::Range;
use std::sync::Arc;

use hashbrown::HashMap;
use rustc_hash::{FxBuildHasher, FxHashSet};
use smallvec::SmallVec;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::Alignment;
use vortex_error::SharedVortexResult;

use crate::budget::segment_budget::InputProgressGuard;
use crate::budget::{ResidentBytesPermit, SegmentBudget};
use crate::io::read_batch::{BatchSink, BatchSlotId};
use crate::io::scope::ScopeId;
use crate::io::session::{CompletionSink, SessionId, SessionInbox};
use crate::io::types::{
    ByteRead, CoalesceConfig, DispatchPriority, IoRequestId, IoResponse, MemoryPlacement, ReadHint,
};
use crate::sync::CallbackPanicGuard;

use super::IoScheduler;
use super::reservation::PhysicalReadReservation;
use super::seeds::{SeedKey, SeedQueue};

pub(super) type DemandKey = (ByteRead, MemoryPlacement);
pub(super) type ReadMemberKeys = SmallVec<[DemandKey; 1]>;
pub(super) type ResponsesBySession = SmallVec<[(SessionId, Arc<SessionInbox>, Vec<IoResponse>); 2]>;
pub(super) type BatchSlotCompletion = (BatchSlotId, SharedVortexResult<BufferHandle>);
pub(super) type ResponsesByBatch =
    SmallVec<[(usize, BatchSink, SmallVec<[BatchSlotCompletion; 1]>); 2]>;

/// Buffer owners and budget wakers can reenter the scheduler. Keep both
/// alive until the demand guard protecting their removal has been dropped.
#[derive(Default)]
pub(super) struct DeferredCacheDrops {
    values: SmallVec<[(BufferHandle, Option<ResidentBytesPermit>); 2]>,
    refunds: Option<InputProgressGuard>,
}

impl Drop for DeferredCacheDrops {
    fn drop(&mut self) {
        for item in self.values.drain(..) {
            let _ = CallbackPanicGuard::invoke(|| drop(item));
        }
    }
}

impl DeferredCacheDrops {
    // Start before unlinking a paid reference. The turn outlives the
    // last destructor, including a synchronously re-entering refund.
    pub(super) fn protect(&mut self, budget: Option<&SegmentBudget>) {
        if self.refunds.is_none() {
            self.refunds = budget.and_then(SegmentBudget::input_progress_guard);
        }
    }

    pub(super) fn dispose(mut self, budget: Option<&SegmentBudget>) {
        if self.values.len() > 1 {
            self.protect(budget);
        }
    }

    pub(super) fn buffer(&mut self, buffer: BufferHandle, permit: Option<ResidentBytesPermit>) {
        self.values.push((buffer, permit));
    }

    pub(super) fn entry(&mut self, removed: Option<DemandEntry>) {
        if let Some(entry) = removed
            && let DemandEntryState::Held {
                buffer, _permit, ..
            } = entry.state
        {
            self.values.push((buffer, _permit));
        }
    }

    pub(super) fn slab(&mut self, slab: CoalescedSlab) {
        self.values.push((slab.buffer, slab._permit));
    }
}

pub(super) type ImmediateResponse = (
    CompletionSink,
    SharedVortexResult<(BufferHandle, Alignment, Option<std::ops::Range<usize>>)>,
);

/// Explicit lifecycle state of a logical [`ByteRead`] entry inside an `ObjectShard` (`AGENTS.md` #3).
pub(super) enum DemandEntryState {
    /// Queued in `StripeDemand`, optionally seeded in `StripeDemand::seeds` at `(DispatchPriority, seq)`.
    Wanted { seed_key: Option<SeedKey> },
    /// Merged into an active `PhysicalRead` currently dispatched to the external I/O driver.
    InFlight,
    /// Previously fetched via coalescing (`Announce`/`Prefetch`); detached slice retained until consumed or scope-dropped (`R4`, `S9`).
    Held {
        // Capture declared alignment outside the lock, including for devices.
        alignment: Alignment,
        backing_bytes: usize,
        buffer: BufferHandle,
        _permit: Option<ResidentBytesPermit>,
    },
}

pub(super) struct FetchSubscriber {
    /// The highest priority among live subscribers determines the credit
    /// available to a queued transfer.
    /// A passive join has no authority to start a transfer.
    pub(super) priority: Option<DispatchPriority>,
    /// This consumer cannot shed a wider allocation under hard pressure.
    pub(super) extent: Extent,
    pub(super) live: super::PendingFetchGuard,
    /// A device might be unable to satisfy a stronger sibling or hint.
    pub(super) alignment: Alignment,
    pub(super) session_id: SessionId,
    pub(super) scope_id: ScopeId,
    pub(super) retain: bool,
    pub(super) sink: CompletionSink,
}

/// A one-shot cache interest. Announcements may piggyback on another
/// transfer, whereas a prefetch may also start one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RetentionInterest {
    Scope(ReadHint),
    ReadAhead {
        owner: (SessionId, IoRequestId),
        hint: ReadHint,
    },
}

impl RetentionInterest {
    fn hint(self) -> ReadHint {
        match self {
            Self::Scope(hint) | Self::ReadAhead { hint, .. } => hint,
        }
    }

    pub(super) fn owner(self) -> Option<(SessionId, IoRequestId)> {
        match self {
            Self::Scope(_) => None,
            Self::ReadAhead { owner, .. } => Some(owner),
        }
    }
}

pub(super) struct Retainer {
    pub alignment: Alignment,
    pub scope: ScopeId,
    pub interest: RetentionInterest,
}

impl Retainer {
    pub fn consumed_by(&self, scope: ScopeId) -> bool {
        self.interest.owner().is_none() && self.scope == scope
    }
}

pub(super) struct DemandEntry {
    pub(super) state: DemandEntryState,
    /// Active `Fetch` subscribers awaiting completion delivery.
    pub(super) subscribers: SmallVec<[FetchSubscriber; 2]>,
    /// One-shot retaining scopes (`Announce` or `Prefetch`) keeping coalesced hits in `DemandEntryState::Held`
    /// until the first `Fetch` from that scope consumes them.
    pub(super) retainers: SmallVec<[Retainer; 2]>,
    /// Multi-consumer retaining scopes (`IoRequest::scope_retain`) keeping shared segments (e.g.
    /// multi-morsel column chunks, `Dict::values`, straddled `List` elements, zone stats) in
    /// `DemandEntryState::Held` across sibling workers sharing one `IoScope` until budget-evicted or dropped.
    pub(super) shared_scopes: SmallVec<[ScopeId; 2]>,
}

impl DemandEntry {
    pub(super) fn has_retry(&self) -> bool {
        self.subscribers
            .iter()
            .any(|subscriber| subscriber.extent == Extent::Retry)
    }

    pub(super) fn required_alignment(&self) -> Option<Alignment> {
        self.subscribers
            .iter()
            .filter(|f| f.priority.is_some_and(|p| p.is_required()))
            .map(|f| f.alignment)
            .max()
    }

    /// The range index describes membership only. Price a transfer using
    /// live sponsors. A speculative join cannot expand a required span.
    pub(super) fn alignment(&self) -> Alignment {
        self.required_alignment()
            .or_else(|| {
                self.subscribers
                    .iter()
                    .filter(|f| f.priority.is_some())
                    .map(|f| f.alignment)
                    .chain(self.retainers.iter().map(|r| r.alignment))
                    .max()
            })
            .unwrap_or(Alignment::new(1))
    }

    pub(super) fn commit_retention(&mut self) {
        for subscriber in &self.subscribers {
            if subscriber.retain && !self.shared_scopes.contains(&subscriber.scope_id) {
                self.shared_scopes.push(subscriber.scope_id);
            }
        }
    }

    pub(super) fn retain(&mut self, retainer: Retainer) {
        for previous in &mut self.retainers {
            if previous.scope != retainer.scope {
                continue;
            }
            if previous.interest == retainer.interest {
                previous.alignment = previous.alignment.max(retainer.alignment);
                return;
            }
            if previous.interest.owner().is_none() && retainer.interest.owner().is_none() {
                previous.alignment = previous.alignment.max(retainer.alignment);
                previous.interest = RetentionInterest::Scope(ReadHint::Prefetch);
                return;
            }
        }
        self.retainers.push(retainer);
    }

    /// A hint sponsors one attempt. After a decline, an incompatible
    /// cache hit or an isolated retry it may still share the next result,
    /// but only a surviving required consumer may fund that retry.
    #[must_use]
    pub(super) fn reopen(&mut self, seed_key: Option<SeedKey>) -> DemandEntryState {
        for subscriber in &mut self.subscribers {
            if subscriber.priority == Some(DispatchPriority::Speculative) {
                subscriber.priority = None;
            }
        }
        for retainer in &mut self.retainers {
            match &mut retainer.interest {
                RetentionInterest::ReadAhead { hint, .. } | RetentionInterest::Scope(hint) => {
                    *hint = ReadHint::Announce;
                }
            }
        }
        std::mem::replace(&mut self.state, DemandEntryState::Wanted { seed_key })
    }

    /// A passive sibling can join this session's wave, never initiate it.
    pub(super) fn seeds_for(&self, id: SessionId) -> bool {
        self.subscribers
            .iter()
            .any(|w| w.priority.is_some() && w.session_id == id)
            || self.retainers.iter().any(|r| {
                r.interest.hint() == ReadHint::Prefetch
                    && r.interest.owner().is_some_and(|(session, _)| session == id)
            })
    }

    pub(super) fn has_session(&self, id: SessionId) -> bool {
        self.subscribers
            .iter()
            .any(|w| w.priority.is_some() && w.session_id == id)
            || self
                .retainers
                .iter()
                .any(|r| r.interest.owner().is_some_and(|(session, _)| session == id))
    }

    /// An issued transfer can outlive its sponsor while a subscriber waits.
    pub(super) fn needs_flight(&self) -> bool {
        !self.subscribers.is_empty() || self.live_priority().is_some()
    }

    pub(super) fn live_priority(&self) -> Option<DispatchPriority> {
        self.subscribers
            .iter()
            .filter_map(|subscriber| subscriber.priority)
            .min()
            .or_else(|| {
                self.retainers
                    .iter()
                    .any(|r| r.interest.hint() == ReadHint::Prefetch)
                    .then_some(DispatchPriority::Speculative)
            })
    }

    /// A passive announcement and a speculative seed both need speculative
    /// credit when they enlarge another subscriber's transfer.
    pub(super) fn has_required_seed(&self) -> bool {
        matches!(
            self.state,
            DemandEntryState::Wanted {
                seed_key: Some((DispatchPriority::Pioneer | DispatchPriority::Demand, _)),
            }
        )
    }

    pub(super) fn has_consumers(&self) -> bool {
        !self.subscribers.is_empty() || !self.retainers.is_empty() || !self.shared_scopes.is_empty()
    }
}

pub(super) struct InFlightGroup {
    pub(super) physical_read: ByteRead,
    pub(super) placement: MemoryPlacement,
    pub(super) reservation: PhysicalReadReservation,
    pub(super) member_keys: ReadMemberKeys,
    /// A hint may disappear before completion, but its bytes are still
    /// part of the physical transfer the driver was asked to perform.
    pub(super) speculative_span: bool,
}

pub(super) struct CoalescedSlab {
    pub(super) backing_bytes: usize,
    pub(super) placement: MemoryPlacement,
    pub(super) offset: u64,
    pub(super) end: u64,
    pub(super) buffer: BufferHandle,
    /// Each cache grant has a scope and a normalized target. Multiple grants
    /// on the same backing still consume just one permit.
    pub(super) owners: FxHashSet<(ScopeId, ByteRead)>,
    pub(super) _permit: Option<ResidentBytesPermit>,
}

impl IoScheduler {
    pub(super) fn requires_in_place(&self, placement: MemoryPlacement) -> bool {
        !placement.is_host() || self.budget().is_some_and(|b| b.reserves_host_io())
    }

    pub(super) fn hard_host(&self, placement: MemoryPlacement) -> bool {
        placement.is_host() && self.budget().is_some_and(|b| b.accountant().is_some())
    }

    /// A metered host can always choose a correctly aligned transfer over
    /// holding an optional allocation while trying to fund a second copy.
    /// Devices cannot rely on the core to copy the cached bytes.
    pub(super) fn cache_fits(
        &self,
        (read, placement): DemandKey,
        alignment: Alignment,
        start: usize,
        backing_bytes: usize,
        exact: bool,
    ) -> bool {
        (!exact || backing_bytes <= read.len())
            && (!self.requires_in_place(placement)
                || (alignment >= read.alignment()
                    && start.is_multiple_of(usize::from(read.alignment()))))
    }
}

impl CoalescedSlab {
    /// Locate the newest full hit for a normalized key in this object's stripe.
    /// Check the alignment at the actual interior offset.
    pub(super) fn lookup(
        scheduler: &IoScheduler,
        slabs: &VecDeque<Self>,
        (read, placement): DemandKey,
        exact: bool,
    ) -> Option<(usize, Range<usize>)> {
        let ByteRead::Range {
            byte_offset: offset,
            len_bytes: len,
            ..
        } = read
        else {
            return None;
        };
        let end = offset.checked_add(u64::from(len))?;
        slabs.iter().enumerate().rev().find_map(|(index, slab)| {
            if slab.placement != placement || end > slab.end {
                return None;
            }
            let start = usize::try_from(offset.checked_sub(slab.offset)?).ok()?;
            let stop = start.checked_add(len as usize)?;
            (stop <= slab.buffer.len()
                && scheduler.cache_fits(
                    (read, placement),
                    slab.buffer.alignment(),
                    start,
                    slab.backing_bytes,
                    exact,
                ))
            .then_some((index, start..stop))
        })
    }
}

pub(super) struct StripeDemand {
    /// Set under the demand lock before draining, including for flushes that pinned the old shard.
    pub(super) retired: bool,
    pub(super) retained: usize,
    pub(super) next_read_seq: u32,
    pub(super) entries: HashMap<DemandKey, DemandEntry, FxBuildHasher>,
    /// Only coalescing objects index positional reads. Membership changes
    /// on commit, cancellation and rejection never scan unrelated ranges.
    /// A seed reissued after a mixed read failed stays out of this index
    /// so it can neither gather neighbors nor be gathered by another seed.
    pub(super) wanted_ranges: BTreeSet<(MemoryPlacement, u64, u32)>,
    pub(super) position: Option<super::ready::Position>,
    pub(super) seeds: SeedQueue,
    pub(super) in_flight: HashMap<u32, InFlightGroup, FxBuildHasher>,
    /// Budget-accounted, scope-bound cache of recently completed coalesced reads that bridged
    /// inter-member gaps. Eliminates Wave-2 re-reads of gap bytes (e.g. `Dict` codes or sibling
    /// projected columns sitting between Wave-1 filter chunks) without issuing extra I/O or
    /// violating `AllFalse` zero-read invariants. Evicted first under budget pressure and dropped
    /// automatically when retaining scopes drop.
    pub(super) gap_slabs: VecDeque<CoalescedSlab>,
}

impl StripeDemand {
    pub(super) fn new() -> Self {
        Self {
            retired: false,
            retained: 0,
            next_read_seq: 1,
            entries: HashMap::with_hasher(FxBuildHasher),
            wanted_ranges: BTreeSet::new(),
            position: None,
            seeds: SeedQueue::default(),
            in_flight: HashMap::with_hasher(FxBuildHasher),
            gap_slabs: VecDeque::new(),
        }
    }

    pub(super) fn remove_wanted(&mut self, (read, placement): DemandKey) {
        if let ByteRead::Range {
            byte_offset: offset,
            len_bytes: len,
            ..
        } = read
        {
            self.wanted_ranges.remove(&(placement, offset, len));
        }
    }

    /// An irrevocable alias cannot pin a neighbor's bytes. A dense
    /// transfer for a single batch is already covered by its slots.
    /// Check the live members again after unlocked admission callbacks.
    pub(super) fn accepts_backing(
        &self,
        physical: ByteRead,
        member_keys: &[DemandKey],
        available: usize,
    ) -> bool {
        if member_keys.len() <= 1 {
            return true;
        }
        let ByteRead::Range {
            byte_offset: start,
            len_bytes: len,
            ..
        } = physical
        else {
            return false;
        };
        let mut owner = None;
        let mut spans = SmallVec::<[(u64, u64); 4]>::new();
        for key in member_keys {
            // Coverage comes only from slots which can take this result.
            // An uncovered suffix may be reissued under a separate grant.
            if !physical.covers(key.0, available) {
                continue;
            }
            let Some(entry) = self.entries.get(key) else {
                continue;
            };
            let ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                ..
            } = key.0
            else {
                return false;
            };
            let mut direct = false;
            for subscriber in &entry.subscribers {
                // Optional subscribers cannot expand or veto a required transfer.
                if subscriber.extent != Extent::Covered
                    || subscriber
                        .priority
                        .is_none_or(|p| p == DispatchPriority::Speculative)
                {
                    continue;
                }
                let CompletionSink::Batch { batch, .. } = &subscriber.sink else {
                    if key.0.len() < physical.len() {
                        return false;
                    }
                    continue;
                };
                if *owner.get_or_insert(batch.ptr_addr()) != batch.ptr_addr() {
                    return false;
                }
                direct = true;
            }
            if direct {
                spans.push((offset, offset.saturating_add(u64::from(len))));
            }
        }
        if spans.is_empty() {
            return true;
        }
        spans.sort_unstable();
        let mut end = start;
        for (lo, hi) in spans {
            if lo > end {
                return false;
            }
            end = end.max(hi);
        }
        end >= start.saturating_add(u64::from(len))
    }

    pub(super) fn can_coalesce(&self, (read, placement): DemandKey) -> bool {
        if self
            .entries
            .get(&(read, placement))
            .is_some_and(DemandEntry::has_retry)
        {
            return false;
        }

        matches!(read, ByteRead::Range { byte_offset: offset, len_bytes: len, .. }
            if self.wanted_ranges.contains(&(placement, offset, len)))
    }

    /// Bidirectional aligned range coalescing planner around `seed` within [`MemoryPlacement`]
    /// (`DESIGN.md` §4.1, `PR #12594`).
    ///
    /// Strictly non-mutating on `entries` and `wanted_ranges`: callers MUST invoke
    /// [`Self::commit_coalesced_members`] only after budget reservation succeeds!
    pub(super) fn plan_coalesced_range(
        &self,
        seed_placement: MemoryPlacement,
        seed_offset: u64,
        seed_len: u32,
        seed_align: Alignment,
        cfg: Option<CoalesceConfig>,
        session_filter: Option<SessionId>,
    ) -> (ByteRead, ReadMemberKeys) {
        let mut start = seed_offset;
        let mut end = seed_offset.saturating_add(u64::from(seed_len));
        let mut max_align = seed_align;
        let mut member_keys = ReadMemberKeys::new();
        member_keys.push((
            ByteRead::range_aligned(seed_offset, seed_len, seed_align),
            seed_placement,
        ));

        let Some(config) = cfg else {
            return (
                ByteRead::range_aligned(start, seed_len, max_align),
                member_keys,
            );
        };

        if u64::from(seed_len) < config.max_span_bytes {
            let alignment = |off, len| {
                let entry = &self.entries[&(ByteRead::range(off, len), seed_placement)];
                session_filter
                    .is_none_or(|id| entry.has_session(id))
                    .then(|| entry.alignment())
            };
            let first = (seed_placement, 0, 0);
            let pivot = (seed_placement, seed_offset, 0);
            let last = (seed_placement, u64::MAX, u32::MAX);
            let mut skipped_right: Vec<(u64, u32, Alignment)> = Vec::new();
            let mut skipped_left: Vec<(u64, u32, Alignment)> = Vec::new();

            let seed_start = start;
            let mut useful_bytes = end.saturating_sub(start);
            let mut right_cov_end = end;
            let mut left_cov_start = seed_start;

            // Grow right across offsets >= seed_offset within `seed_placement`.
            for &(_, off, len) in self.wanted_ranges.range(pivot..=last) {
                if off == seed_offset && len == seed_len {
                    continue;
                }
                let gap = off.saturating_sub(end);
                if gap > config.max_gap_bytes {
                    break;
                }
                let Some(align) = alignment(off, len) else {
                    continue;
                };
                let mut cand_align = max_align.max(align);
                let cand_right = off.saturating_add(u64::from(len));
                let mut cand_end = end.max(cand_right);
                for &(so, sl, sa) in &skipped_right {
                    cand_end = cand_end.max(so.saturating_add(u64::from(sl)));
                    cand_align = cand_align.max(sa);
                }
                let align_mask = (cand_align.exponent() as u64).min(62);
                let step = 1u64 << align_mask;
                let aligned_start = start & !(step - 1);
                let span = cand_end.saturating_sub(aligned_start);
                if span <= config.max_span_bytes && span <= u64::from(u32::MAX) {
                    let mut total_useful = useful_bytes;
                    let mut cov_e = right_cov_end;
                    for &(so, sl, _) in &skipped_right {
                        let se = so.saturating_add(u64::from(sl));
                        total_useful =
                            total_useful.saturating_add(se.saturating_sub(so.max(cov_e)));
                        cov_e = cov_e.max(se);
                    }
                    total_useful =
                        total_useful.saturating_add(cand_right.saturating_sub(off.max(cov_e)));
                    cov_e = cov_e.max(cand_right);

                    let allows = gap <= config.unconditional_gap_bytes
                        || span <= total_useful.saturating_mul(2);
                    if allows {
                        for (so, sl, sa) in skipped_right.drain(..) {
                            member_keys.push((ByteRead::range_aligned(so, sl, sa), seed_placement));
                        }
                        start = aligned_start;
                        end = cand_end;
                        max_align = cand_align;
                        useful_bytes = total_useful;
                        right_cov_end = cov_e;
                        member_keys
                            .push((ByteRead::range_aligned(off, len, align), seed_placement));
                    } else {
                        skipped_right.push((off, len, align));
                    }
                }
            }

            // Grow left across offsets < seed_offset in reverse order within `seed_placement`.
            for &(_, off, len) in self.wanted_ranges.range(first..pivot).rev() {
                let Some(align) = alignment(off, len) else {
                    continue;
                };
                let cand_right = off.saturating_add(u64::from(len));
                let gap = start.saturating_sub(cand_right);
                if gap > config.max_gap_bytes {
                    break;
                }
                let mut cand_align = max_align.max(align);
                let mut raw_start = start.min(off);
                let mut cand_end = end.max(cand_right);
                for &(so, sl, sa) in &skipped_left {
                    raw_start = raw_start.min(so);
                    cand_end = cand_end.max(so.saturating_add(u64::from(sl)));
                    cand_align = cand_align.max(sa);
                }
                let step = 1u64 << (cand_align.exponent() as u64).min(62);
                let aligned_start = raw_start & !(step - 1);
                let span = cand_end.saturating_sub(aligned_start);
                if span <= config.max_span_bytes && span <= u64::from(u32::MAX) {
                    let mut total_useful = useful_bytes;
                    let mut cov_s = left_cov_start;
                    for &(so, sl, _) in &skipped_left {
                        let se = so.saturating_add(u64::from(sl));
                        total_useful =
                            total_useful.saturating_add(se.min(cov_s).saturating_sub(so));
                        cov_s = cov_s.min(so);
                    }
                    total_useful =
                        total_useful.saturating_add(cand_right.min(cov_s).saturating_sub(off));
                    cov_s = cov_s.min(off);

                    let allows = gap <= config.unconditional_gap_bytes
                        || span <= total_useful.saturating_mul(2);
                    if allows {
                        for (so, sl, sa) in skipped_left.drain(..) {
                            member_keys.push((ByteRead::range_aligned(so, sl, sa), seed_placement));
                        }
                        start = aligned_start;
                        end = cand_end;
                        max_align = cand_align;
                        useful_bytes = total_useful;
                        left_cov_start = cov_s;
                        member_keys
                            .push((ByteRead::range_aligned(off, len, align), seed_placement));
                    } else {
                        skipped_left.push((off, len, align));
                    }
                }
            }
        }

        let phys_len = u32::try_from(end - start).unwrap_or(u32::MAX);
        let physical = ByteRead::range_aligned(start, phys_len, max_align);
        (physical, member_keys)
    }

    /// Commits `members` to `DemandEntryState::InFlight` and strips them from `wanted_ranges`.
    pub(super) fn commit_coalesced_members(&mut self, member_keys: &[DemandKey]) {
        for &m in member_keys {
            if let Some(m_entry) = self.entries.get_mut(&m) {
                if let DemandEntryState::Wanted {
                    seed_key: Some(seed_key),
                } = m_entry.state
                {
                    self.seeds.remove(seed_key);
                }
                m_entry.state = DemandEntryState::InFlight;
            }
        }
        if !self.wanted_ranges.is_empty() {
            for &member in member_keys {
                self.remove_wanted(member);
            }
        }
    }

    /// Evicts retained `gap_slabs` (first) and `DemandEntryState::Held` Host slices up to `target_bytes`.
    pub(super) fn evict_held_host_bytes(
        &mut self,
        target_bytes: usize,
        retired: &mut DeferredCacheDrops,
    ) {
        let target = self.retained.saturating_sub(target_bytes);
        while self.retained > target {
            let Some(slab) = self.gap_slabs.pop_front() else {
                break;
            };
            self.retained -= slab.buffer.len();
            retired.slab(slab);
        }
        if self.retained <= target {
            return;
        }
        let mut held_keys: SmallVec<[DemandKey; 8]> = SmallVec::new();
        let mut planned_reclaim = 0usize;
        let target_bytes = self.retained - target;
        for (&key, entry) in &self.entries {
            if key.1 == MemoryPlacement::Host
                && let DemandEntryState::Held { buffer, .. } = &entry.state
            {
                held_keys.push(key);
                planned_reclaim = planned_reclaim.saturating_add(buffer.len());
                if planned_reclaim >= target_bytes {
                    break;
                }
            }
        }
        for key in held_keys {
            let removed = self.entries.remove(&key);
            if let Some(DemandEntryState::Held { buffer, .. }) = removed.as_ref().map(|e| &e.state)
            {
                self.retained -= buffer.len();
            }
            retired.entry(removed);
        }
    }
}
