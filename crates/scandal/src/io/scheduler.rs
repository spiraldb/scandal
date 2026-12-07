//! Owned hardened sans-IO `IoScheduler` (`DESIGN.md` §4.1–4.2, `PR #12594`, `R4`, `R12`, `R19`, `S2`, `S9`).

#![allow(clippy::type_complexity)]

use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};

use hashbrown::HashMap;
use parking_lot::{Mutex, RwLock};
use rustc_hash::FxBuildHasher;
use smallvec::SmallVec;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::Alignment;
use vortex_error::{SharedVortexResult, vortex_err};

use crate::budget::{CachedPermit, DetachPolicy, SegmentBudget};
use crate::sync::{WaitQueue, Waiter};

use super::object::{ObjectId, ObjectIdentity, ObjectSpec};
use super::read_batch::{BatchSlotId, ReadBatch};
use super::scope::{IoScope, ScopeId};
use super::session::{CompletionSink, IoSession, SessionId, SessionInbox};
use super::types::{
    ByteRead, CoalesceConfig, Completion, IoIntent, IoLimits, IoRequestId, MemoryPlacement,
    PhysicalRead, PhysicalReadId, Priority, ReadResult,
};

type DemandKey = (ByteRead, MemoryPlacement);
type WantedRangeItem = (MemoryPlacement, u64, u32, Alignment);

/// Explicit lifecycle state of a logical [`ByteRead`] entry inside an `ObjectShard` (`AGENTS.md` #3).
enum EntryState {
    /// Queued in `Demand`, optionally seeded in `Demand::seeds` at `(Priority, seq)`.
    Wanted { seed_key: Option<(Priority, u64)> },
    /// Merged into an active `PhysicalRead` currently dispatched to the external I/O driver.
    InFlight { _read_id: PhysicalReadId },
    /// Previously fetched via coalescing (`Announce`/`Prefetch`); detached slice retained until consumed or scope-dropped (`R4`, `S9`).
    Held {
        buffer: BufferHandle,
        _permit: Option<CachedPermit>,
    },
}

struct FetchWaiter {
    session_id: SessionId,
    scope_id: ScopeId,
    request_id: IoRequestId,
    sink: CompletionSink,
}

struct DemandEntry {
    alignment: Alignment,
    state: EntryState,
    /// Active `Fetch` subscribers awaiting completion delivery.
    fetches: SmallVec<[FetchWaiter; 2]>,
    /// One-shot retaining scopes (`Announce` or `Prefetch`) keeping coalesced hits in `EntryState::Held`
    /// until the first `Fetch` from that scope consumes them.
    retainers: SmallVec<[ScopeId; 2]>,
    /// Multi-consumer retaining scopes (`IoRequest::scope_retain`) keeping shared segments (e.g.
    /// multi-morsel column chunks, `Dict::values`, straddled `List` elements, zone stats) in
    /// `EntryState::Held` across sibling workers sharing one `IoScope` until budget-evicted or dropped.
    shared_scopes: SmallVec<[ScopeId; 2]>,
}

struct InFlightGroup {
    physical_read: ByteRead,
    placement: MemoryPlacement,
    byte_len: usize,
    budget_reserved: bool,
    members: Vec<DemandKey>,
}

struct CoalescedSlab {
    placement: MemoryPlacement,
    offset: u64,
    end: u64,
    buffer: BufferHandle,
    scopes: SmallVec<[ScopeId; 2]>,
    sessions: SmallVec<[SessionId; 2]>,
    _permit: Option<CachedPermit>,
}

struct Demand {
    object_len: Option<u64>,
    in_flight_count: usize,
    next_read_seq: u32,
    entries: HashMap<DemandKey, DemandEntry, FxBuildHasher>,
    /// Ordered positional ranges `(placement, offset, len, align)` currently in `EntryState::Wanted`
    /// for $O(\log M)$ placement-isolated neighbor coalescing!
    wanted_ranges: Vec<WantedRangeItem>,
    wanted_sorted: bool,
    /// Priority-ordered seed queues `[Pioneer, Demand, Prefetch]` using ring buffers (0 BTreeMap allocs!).
    seeds: [VecDeque<(u64, DemandKey)>; 3],
    in_flight: HashMap<u32, InFlightGroup, FxBuildHasher>,
    /// Budget-accounted, scope-bound cache of recently completed coalesced reads that bridged
    /// inter-member gaps. Eliminates Wave-2 re-reads of gap bytes (e.g. `Dict` codes or sibling
    /// projected columns sitting between Wave-1 filter chunks) without issuing extra I/O or
    /// violating `AllFalse` zero-read invariants. Evicted first under budget pressure and dropped
    /// automatically when retaining scopes drop.
    gap_slabs: VecDeque<CoalescedSlab>,
}

impl Demand {
    fn new(object_len: Option<u64>) -> Self {
        Self {
            object_len,
            in_flight_count: 0,
            next_read_seq: 1,
            entries: HashMap::with_hasher(FxBuildHasher),
            wanted_ranges: Vec::new(),
            wanted_sorted: true,
            seeds: [VecDeque::new(), VecDeque::new(), VecDeque::new()],
            in_flight: HashMap::with_hasher(FxBuildHasher),
            gap_slabs: VecDeque::new(),
        }
    }

    #[inline]
    fn has_seeds(&self) -> bool {
        !self.seeds[0].is_empty() || !self.seeds[1].is_empty() || !self.seeds[2].is_empty()
    }

    #[inline]
    fn peek_seed(&mut self) -> Option<(Priority, u64, DemandKey)> {
        while let Some(&(seq, k)) = self.seeds[0].front() {
            if let Some(e) = self.entries.get(&k)
                && matches!(
                    e.state,
                    EntryState::Wanted {
                        seed_key: Some((Priority::Pioneer, s))
                    } if s == seq
                )
            {
                return Some((Priority::Pioneer, seq, k));
            }
            let _ = self.seeds[0].pop_front();
        }
        while let Some(&(seq, k)) = self.seeds[1].front() {
            if let Some(e) = self.entries.get(&k)
                && matches!(
                    e.state,
                    EntryState::Wanted {
                        seed_key: Some((Priority::Demand, s))
                    } if s == seq
                )
            {
                return Some((Priority::Demand, seq, k));
            }
            let _ = self.seeds[1].pop_front();
        }
        while let Some(&(seq, k)) = self.seeds[2].front() {
            if let Some(e) = self.entries.get(&k)
                && matches!(
                    e.state,
                    EntryState::Wanted {
                        seed_key: Some((Priority::Prefetch, s))
                    } if s == seq
                )
            {
                return Some((Priority::Prefetch, seq, k));
            }
            let _ = self.seeds[2].pop_front();
        }
        None
    }

    #[inline]
    fn pop_seed_front(&mut self, prio: Priority) {
        let _ = self.seeds[prio as usize].pop_front();
    }

    fn ensure_wanted_sorted(&mut self) {
        if !self.wanted_sorted {
            self.wanted_ranges
                .sort_unstable_by_key(|&(plc, off, len, _)| (plc, off, len));
            self.wanted_ranges.dedup_by(|a, b| {
                if a.0 == b.0 && a.1 == b.1 && a.2 == b.2 {
                    if a.3 > b.3 {
                        b.3 = a.3;
                    }
                    true
                } else {
                    false
                }
            });
            self.wanted_sorted = true;
        }
    }

    fn normalize_read(&self, read: ByteRead) -> ByteRead {
        match (read, self.object_len) {
            (ByteRead::Suffix { len }, Some(total_len)) => {
                let actual = u64::from(len).min(total_len);
                let offset = total_len - actual;
                ByteRead::Range {
                    offset,
                    len: u32::try_from(actual).unwrap_or(u32::MAX),
                    alignment: Alignment::new(8),
                }
            }
            (other, _) => other,
        }
    }

    /// Bidirectional aligned range coalescing planner around `seed` within [`MemoryPlacement`]
    /// (`DESIGN.md` §4.1, `PR #12594`).
    ///
    /// Strictly non-mutating on `entries` and `wanted_ranges`: callers MUST invoke
    /// [`Self::commit_coalesced_members`] only after budget reservation succeeds!
    fn plan_coalesced_range(
        &mut self,
        seed_placement: MemoryPlacement,
        seed_offset: u64,
        seed_len: u32,
        seed_align: Alignment,
        cfg: Option<CoalesceConfig>,
    ) -> (ByteRead, Vec<DemandKey>) {
        self.ensure_wanted_sorted();

        let mut start = seed_offset;
        let mut end = seed_offset.saturating_add(u64::from(seed_len));
        let mut max_align = seed_align;
        let mut members = Vec::with_capacity(8);
        members.push((
            ByteRead::range_aligned(seed_offset, seed_len, seed_align),
            seed_placement,
        ));

        let Some(config) = cfg else {
            return (ByteRead::range_aligned(start, seed_len, max_align), members);
        };

        if u64::from(seed_len) < config.max_size {
            let plc_lo = self
                .wanted_ranges
                .partition_point(|&(plc, _, _, _)| plc < seed_placement);
            let plc_hi = self
                .wanted_ranges
                .partition_point(|&(plc, _, _, _)| plc <= seed_placement);
            let plc_slice = &self.wanted_ranges[plc_lo..plc_hi];
            let seed_pos =
                plc_slice.partition_point(|&(_, off, len, _)| (off, len) < (seed_offset, 0));

            let mut skipped_right: Vec<(u64, u32, Alignment)> = Vec::new();
            let mut skipped_left: Vec<(u64, u32, Alignment)> = Vec::new();

            // Grow right across offsets >= seed_offset within `seed_placement`.
            for &(_, off, len, align) in &plc_slice[seed_pos..] {
                if off == seed_offset && len == seed_len {
                    continue;
                }
                let gap = off.saturating_sub(end);
                if gap > config.distance {
                    break;
                }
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
                if span <= config.max_size && span <= u64::from(u32::MAX) {
                    let allows = gap <= config.unconditional_gap
                        || Self::within_member_waste_budget(
                            &members,
                            &skipped_right,
                            (off, cand_right),
                            span,
                        );
                    if allows {
                        for (so, sl, sa) in skipped_right.drain(..) {
                            members.push((ByteRead::range_aligned(so, sl, sa), seed_placement));
                        }
                        start = aligned_start;
                        end = cand_end;
                        max_align = cand_align;
                        members.push((ByteRead::range_aligned(off, len, align), seed_placement));
                    } else {
                        skipped_right.push((off, len, align));
                    }
                }
            }

            // Grow left across offsets < seed_offset in reverse order within `seed_placement`.
            for &(_, off, len, align) in plc_slice[..seed_pos].iter().rev() {
                let cand_right = off.saturating_add(u64::from(len));
                let gap = start.saturating_sub(cand_right);
                if gap > config.distance {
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
                if span <= config.max_size && span <= u64::from(u32::MAX) {
                    let allows = gap <= config.unconditional_gap
                        || Self::within_member_waste_budget(
                            &members,
                            &skipped_left,
                            (off, cand_right),
                            span,
                        );
                    if allows {
                        for (so, sl, sa) in skipped_left.drain(..) {
                            members.push((ByteRead::range_aligned(so, sl, sa), seed_placement));
                        }
                        start = aligned_start;
                        end = cand_end;
                        max_align = cand_align;
                        members.push((ByteRead::range_aligned(off, len, align), seed_placement));
                    } else {
                        skipped_left.push((off, len, align));
                    }
                }
            }
        }

        let phys_len = u32::try_from(end - start).unwrap_or(u32::MAX);
        (ByteRead::range_aligned(start, phys_len, max_align), members)
    }

    fn within_member_waste_budget(
        members: &[DemandKey],
        skipped: &[(u64, u32, Alignment)],
        cand: (u64, u64),
        span: u64,
    ) -> bool {
        let mut intervals = Vec::with_capacity(members.len() + skipped.len() + 1);
        for &(read, _) in members {
            if let ByteRead::Range { offset, len, .. } = read {
                intervals.push((offset, offset.saturating_add(u64::from(len))));
            }
        }
        for &(so, sl, _) in skipped {
            intervals.push((so, so.saturating_add(u64::from(sl))));
        }
        intervals.push(cand);
        intervals.sort_unstable_by_key(|&(s, _)| s);

        let mut useful = 0u64;
        let (mut cur_s, mut cur_e) = intervals[0];
        for &(s, e) in &intervals[1..] {
            if s <= cur_e {
                cur_e = cur_e.max(e);
            } else {
                useful = useful.saturating_add(cur_e.saturating_sub(cur_s));
                cur_s = s;
                cur_e = e;
            }
        }
        useful = useful.saturating_add(cur_e.saturating_sub(cur_s));
        span <= useful.saturating_mul(2)
    }

    /// Commits `members` to `EntryState::InFlight` and strips them from `wanted_ranges`.
    fn commit_coalesced_members(&mut self, members: &[DemandKey], phys_id: PhysicalReadId) {
        for &m in members {
            if let Some(m_entry) = self.entries.get_mut(&m) {
                m_entry.state = EntryState::InFlight { _read_id: phys_id };
            }
        }
        if !self.wanted_ranges.is_empty() {
            if members.len() * 8 >= self.wanted_ranges.len() {
                let entries_ref = &self.entries;
                self.wanted_ranges.retain(|&(plc, off, len, _)| {
                    entries_ref
                        .get(&(ByteRead::range(off, len), plc))
                        .is_some_and(|e| matches!(e.state, EntryState::Wanted { .. }))
                });
            } else {
                self.ensure_wanted_sorted();
                for &(m_read, m_plc) in members {
                    if let ByteRead::Range { offset, len, .. } = m_read
                        && let Ok(pos) = self
                            .wanted_ranges
                            .binary_search_by_key(&(m_plc, offset, len), |&(p, o, l, _)| (p, o, l))
                    {
                        self.wanted_ranges.remove(pos);
                    }
                }
            }
        }
    }

    /// Evicts retained `gap_slabs` (first) and `EntryState::Held` Host slices up to `target_bytes`.
    /// Returns `(total_freed_bytes, freed_gap_slab_bytes)`.
    fn evict_held_host_bytes(&mut self, target_bytes: usize) -> (usize, usize) {
        if target_bytes == 0 {
            return (0, 0);
        }
        let mut freed_slabs = 0usize;
        while freed_slabs < target_bytes {
            let Some(slab) = self.gap_slabs.pop_front() else {
                break;
            };
            freed_slabs = freed_slabs.saturating_add(slab.buffer.len());
            drop(slab);
        }
        let mut freed = freed_slabs;
        if freed >= target_bytes {
            return (freed, freed_slabs);
        }
        let mut held_keys: SmallVec<[DemandKey; 8]> = SmallVec::new();
        let mut planned_reclaim = freed;
        for (&key, entry) in &self.entries {
            if key.1 == MemoryPlacement::Host
                && let EntryState::Held { buffer, .. } = &entry.state
            {
                held_keys.push(key);
                planned_reclaim = planned_reclaim.saturating_add(buffer.len());
                if planned_reclaim >= target_bytes {
                    break;
                }
            }
        }
        for key in held_keys {
            if let Some(removed) = self.entries.remove(&key)
                && let EntryState::Held { buffer, _permit } = removed.state
            {
                freed = freed.saturating_add(buffer.len());
                drop(_permit);
            }
        }
        (freed, freed_slabs)
    }
}

struct ObjectShard {
    id: ObjectId,
    spec: ObjectSpec,
    queued_in_formable: AtomicBool,
    demand: Mutex<Demand>,
}

struct Registry {
    by_id: HashMap<ObjectId, Arc<ObjectShard>, FxBuildHasher>,
    by_identity: HashMap<ObjectIdentity, ObjectId, FxBuildHasher>,
    next_id: u32,
}

/// Hardened sans-IO `IoScheduler` (`DESIGN.md` §4.1–4.2, `PR #12594`, `R4`, `R12`, `R19`, `S2`, `S9`).
///
/// Zero syscalls, zero `Instant::now()`, zero runtime task spawns:
/// - **Gap 1 Closed (Detach-on-Retain)**: Slices cut from coalesced buffers into `EntryState::Held`
///   copy into standalone allocations whenever `slice_len * 4 < parent_len` (`R4`, `S9`).
/// - **Gap 2 Closed (Pioneer Priority + `IoLimits`)**: `Demand::seeds` orders by
///   `(Priority::{Pioneer, Demand, Prefetch}, seq)` and enforces global `IoLimits` + `SegmentBudget` 75% prefetch gate (`R3`, `R19`).
/// - **Gap 3 Closed (`ReadBatch` $O(1)$ Wake)**: Batched `SessionInbox::deliver_batch` routes directly
///   into single-allocation `ReadBatch` slots (`R12`, `S2`).
#[repr(align(128))]
struct PaddedUsize(AtomicUsize);

#[repr(align(128))]
struct PaddedU64(AtomicU64);

pub struct IoScheduler {
    limits: IoLimits,
    budget: Option<SegmentBudget>,
    registry: RwLock<Registry>,
    formable: Mutex<VecDeque<Arc<ObjectShard>>>,
    formable_len: PaddedUsize,
    forming_reads: PaddedUsize,
    in_flight_reads: PaddedUsize,
    in_flight_bytes: PaddedUsize,
    gap_slab_bytes: PaddedUsize,
    held_host_bytes: PaddedUsize,
    next_seed_seq: PaddedU64,
    next_session_id: AtomicU32,
    next_scope_id: AtomicU32,
    active_sessions: Arc<AtomicUsize>,
    driver_queue: WaitQueue,
}

impl fmt::Debug for IoScheduler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IoScheduler")
            .field("limits", &self.limits)
            .field("in_flight_reads", &self.in_flight_reads())
            .field("in_flight_bytes", &self.in_flight_bytes())
            .field(
                "formable_shards",
                &self.formable_len.0.load(Ordering::Relaxed),
            )
            .finish()
    }
}

impl Default for IoScheduler {
    fn default() -> Self {
        Self::new(IoLimits::default(), None)
    }
}

impl IoScheduler {
    /// Creates a new `IoScheduler` governed by `limits` and optional [`SegmentBudget`].
    #[must_use]
    pub fn new(limits: IoLimits, budget: Option<SegmentBudget>) -> Self {
        Self {
            limits,
            budget,
            registry: RwLock::new(Registry {
                by_id: HashMap::with_hasher(FxBuildHasher),
                by_identity: HashMap::with_hasher(FxBuildHasher),
                next_id: 1,
            }),
            formable: Mutex::new(VecDeque::new()),
            formable_len: PaddedUsize(AtomicUsize::new(0)),
            forming_reads: PaddedUsize(AtomicUsize::new(0)),
            in_flight_reads: PaddedUsize(AtomicUsize::new(0)),
            in_flight_bytes: PaddedUsize(AtomicUsize::new(0)),
            gap_slab_bytes: PaddedUsize(AtomicUsize::new(0)),
            held_host_bytes: PaddedUsize(AtomicUsize::new(0)),
            next_seed_seq: PaddedU64(AtomicU64::new(1)),
            next_session_id: AtomicU32::new(1),
            next_scope_id: AtomicU32::new(1),
            active_sessions: Arc::new(AtomicUsize::new(0)),
            driver_queue: WaitQueue::new(),
        }
    }

    /// Configured [`IoLimits`] on this scheduler.
    #[inline]
    #[must_use]
    pub const fn limits(&self) -> IoLimits {
        self.limits
    }

    /// Attached [`SegmentBudget`], if any.
    #[inline]
    #[must_use]
    pub const fn budget(&self) -> Option<&SegmentBudget> {
        self.budget.as_ref()
    }

    /// Registers an [`ObjectSpec`] (deduplicating by `ObjectIdentity`) and returns its [`ObjectId`].
    pub fn register(&self, spec: ObjectSpec) -> ObjectId {
        if let Some(&existing) = self.registry.read().by_identity.get(&spec.identity) {
            return existing;
        }
        let mut reg = self.registry.write();
        if let Some(&existing) = reg.by_identity.get(&spec.identity) {
            return existing;
        }
        let id = ObjectId(reg.next_id);
        reg.next_id = reg.next_id.wrapping_add(1);
        let shard = Arc::new(ObjectShard {
            id,
            demand: Mutex::new(Demand::new(spec.len)),
            spec: spec.clone(),
            queued_in_formable: AtomicBool::new(false),
        });
        reg.by_identity.insert(spec.identity, id);
        reg.by_id.insert(id, shard);
        id
    }

    /// Looks up the `ObjectSpec` for a registered `ObjectId`.
    #[must_use]
    pub fn registration(&self, id: ObjectId) -> Option<ObjectSpec> {
        self.registry.read().by_id.get(&id).map(|s| s.spec.clone())
    }

    /// Unregisters an `ObjectId` from the scheduler.
    pub fn unregister(&self, id: ObjectId) -> bool {
        let removed = {
            let mut reg = self.registry.write();
            if let Some(shard) = reg.by_id.remove(&id) {
                let _ = reg.by_identity.remove(&shard.spec.identity);
                Some(shard)
            } else {
                None
            }
        };
        if let Some(shard) = removed {
            let (drained_slab_bytes, drained_held_bytes) = {
                let mut demand = shard.demand.lock();
                let slabs: usize = demand.gap_slabs.drain(..).map(|s| s.buffer.len()).sum();
                let held: usize = demand
                    .entries
                    .drain()
                    .filter_map(|(k, e)| match e.state {
                        EntryState::Held { buffer, .. } if k.1 == MemoryPlacement::Host => {
                            Some(buffer.len())
                        }
                        _ => None,
                    })
                    .sum();
                (slabs, held)
            };
            if drained_slab_bytes > 0 {
                self.gap_slab_bytes
                    .0
                    .fetch_sub(drained_slab_bytes, Ordering::Relaxed);
            }
            if drained_held_bytes > 0 {
                self.held_host_bytes
                    .0
                    .fetch_sub(drained_held_bytes, Ordering::Relaxed);
            }
            true
        } else {
            false
        }
    }

    /// Creates a new RAII [`IoScope`] bound to this scheduler.
    #[must_use]
    pub fn scope(self: &Arc<Self>) -> IoScope {
        let id = ScopeId(self.next_scope_id.fetch_add(1, Ordering::Relaxed));
        IoScope::new(id, Arc::clone(self))
    }

    /// Creates a new worker [`IoSession`] associated with `scope`.
    #[must_use]
    pub fn session(&self, scope: &IoScope) -> IoSession {
        let id = SessionId(self.next_session_id.fetch_add(1, Ordering::Relaxed));
        IoSession::new(id, scope.id(), Arc::clone(&self.active_sessions))
    }

    /// Number of currently live [`IoSession`]s sharing this scheduler across workers/partitions.
    #[inline]
    #[must_use]
    pub fn active_sessions(&self) -> usize {
        self.active_sessions.load(Ordering::Relaxed)
    }

    /// Current number of in-flight `PhysicalRead`s.
    #[inline]
    #[must_use]
    pub fn in_flight_reads(&self) -> usize {
        self.in_flight_reads.0.load(Ordering::Acquire)
    }

    /// Current bytes in flight across all active `PhysicalRead`s.
    #[inline]
    #[must_use]
    pub fn in_flight_bytes(&self) -> usize {
        self.in_flight_bytes.0.load(Ordering::Acquire)
    }

    /// Lock-free remaining byte headroom available for speculative `IoIntent::Prefetch` staging,
    /// bounded by both `IoLimits::in_flight_bytes` and `SegmentBudget`'s 75% prefetch ceiling.
    #[inline]
    #[must_use]
    pub fn prefetch_headroom_bytes(&self) -> usize {
        const FALLBACK_PREFETCH_CAP: usize = 16 * 1024 * 1024;
        let bdp_headroom = if self.limits.in_flight_bytes > 0 {
            self.limits
                .in_flight_bytes
                .saturating_sub(self.in_flight_bytes())
        } else {
            FALLBACK_PREFETCH_CAP
        };
        match &self.budget {
            Some(budget) => {
                // Evictable `gap_slabs` and Host `EntryState::Held` slices are reclaimed on demand,
                // so exclude them before comparing against the 75% prefetch ceiling (never letting
                // `in_use` above the ceiling look like positive headroom).
                let reclaimable = self
                    .gap_slab_bytes
                    .0
                    .load(Ordering::Relaxed)
                    .saturating_add(self.held_host_bytes.0.load(Ordering::Relaxed));
                let ceiling = budget.capacity_bytes().saturating_sub(budget.capacity_bytes() / 4);
                let non_reclaimable = budget.total_bytes().saturating_sub(reclaimable);
                let effective = ceiling.saturating_sub(non_reclaimable);
                bdp_headroom.min(effective)
            }
            None => bdp_headroom.min(FALLBACK_PREFETCH_CAP),
        }
    }

    /// Returns `true` iff any `PhysicalRead` is currently in flight, being formed in `take_reads`,
    /// or any demand seed is queued.
    #[inline]
    #[must_use]
    pub fn has_pending_io(&self) -> bool {
        self.in_flight_reads.0.load(Ordering::Acquire) > 0
            || self.forming_reads.0.load(Ordering::Acquire) > 0
            || self.formable_len.0.load(Ordering::Acquire) > 0
    }

    /// Lock-free check for whether new demand seeds are waiting to be formed by `take_reads`.
    #[inline]
    #[must_use]
    pub fn has_formable_io(&self) -> bool {
        self.formable_len.0.load(Ordering::Acquire) > 0
    }

    /// Epoch-checked [`Waiter`] notified whenever new formable demand arrives for the I/O driver.
    #[must_use]
    pub fn driver_waiter(&self) -> Waiter {
        self.driver_queue.waiter()
    }

    /// Wakes any task waiting on [`Self::driver_waiter`] (for example when shutting down a shared
    /// multi-worker I/O pump).
    pub fn notify_driver(&self) {
        let _ = self.driver_queue.notify_all();
    }

    /// Returns the known byte length of `object_id` if provided at registration or resolved via a `Suffix` read.
    #[must_use]
    pub fn object_len(&self, object_id: ObjectId) -> Option<u64> {
        let shard = self.registry.read().by_id.get(&object_id).cloned()?;
        let demand = shard.demand.lock();
        demand.object_len
    }

    /// Flushes staged submits and releases from `session` into per-object shards using swap-buffers.
    ///
    /// Hits against `EntryState::Held` resolve synchronously into `session` (`0` extra physical I/O!).
    /// Groups consecutive submits targeting the same `ObjectId` into a single `shard.demand.lock()`
    /// acquisition so 5,000-column `ReadBatch` flushes take 1 lock instead of 5,000!
    pub fn flush(&self, session: &mut IoSession, scope: Option<&IoScope>) {
        if session.submits.is_empty() && session.releases.is_empty() {
            return;
        }

        std::mem::swap(&mut session.submits, &mut session.flushing);
        std::mem::swap(&mut session.releases, &mut session.releasing);

        let scope_id = session.scope_id();
        let session_id = session.id();
        let mut newly_formable = false;

        // 1. Process staged releases grouped by consecutive `ObjectId`.
        if !session.releasing.is_empty() {
            let reg = self.registry.read();
            let mut r_idx = 0;
            while r_idx < session.releasing.len() {
                let obj = session.releasing[r_idx].0.object;
                let run_start = r_idx;
                while r_idx < session.releasing.len() && session.releasing[r_idx].0.object == obj {
                    r_idx += 1;
                }
                if let Some(shard) = reg.by_id.get(&obj) {
                    let mut demand = shard.demand.lock();
                    let mut released_held_bytes = 0usize;
                    let mut any_removed_held = false;
                    for &(target, placement) in &session.releasing[run_start..r_idx] {
                        let norm = demand.normalize_read(target.read);
                        let (removed_held, freed_host) =
                            Self::release_scope_on_entry(&mut demand, (norm, placement), scope_id);
                        any_removed_held |= removed_held;
                        released_held_bytes = released_held_bytes.saturating_add(freed_host);
                    }
                    drop(demand);
                    if released_held_bytes > 0 {
                        self.held_host_bytes
                            .0
                            .fetch_sub(released_held_bytes, Ordering::Relaxed);
                    }
                    if any_removed_held && self.formable_len.0.load(Ordering::Acquire) > 0 {
                        newly_formable = true;
                    }
                }
            }
            session.releasing.clear();
        }

        // 2. Process staged submits grouped by consecutive `ObjectId` (1 shard lock per object run!).
        if !session.flushing.is_empty() {
            let fetch_cnt = session
                .flushing
                .iter()
                .filter(|(r, _)| r.intent.delivers_completion())
                .count();
            if fetch_cnt > 0 {
                session
                    .flushed_fetches
                    .fetch_add(fetch_cnt, Ordering::Release);
            }
            let reg = self.registry.read();
            let mut immediate_hits: SmallVec<
                [(
                    IoRequestId,
                    Option<(ReadBatch, BatchSlotId)>,
                    SharedVortexResult<BufferHandle>,
                ); 4],
            > = SmallVec::new();
            let mut touched_this_flush: SmallVec<[ObjectId; 4]> = SmallVec::new();
            let mut idx = 0;

            while idx < session.flushing.len() {
                let obj_id = session.flushing[idx].0.target.object;
                let run_start = idx;
                while idx < session.flushing.len()
                    && session.flushing[idx].0.target.object == obj_id
                {
                    idx += 1;
                }
                let run_end = idx;

                let Some(shard) = reg.by_id.get(&obj_id) else {
                    for (req, batch_opt) in session.flushing[run_start..run_end].iter_mut() {
                        if req.intent.delivers_completion() {
                            immediate_hits.push((
                                req.request_id,
                                batch_opt.take(),
                                Err(Arc::new(vortex_err!("Unregistered ObjectId {:?}", obj_id))),
                            ));
                        }
                    }
                    continue;
                };

                if let Some(sc) = scope
                    && !touched_this_flush.contains(&obj_id)
                {
                    touched_this_flush.push(obj_id);
                    sc.record_touched(obj_id);
                }

                let mut shard_has_seeds = false;
                {
                    let mut demand = shard.demand.lock();
                    let run_len = run_end - run_start;
                    let has_coalesce = shard.spec.coalesce.is_some();
                    demand.entries.reserve(run_len);
                    if has_coalesce {
                        demand.wanted_ranges.reserve(run_len);
                    }

                    for (req_ref, batch_opt) in session.flushing[run_start..run_end].iter_mut() {
                        let req = *req_ref;
                        let placement = req.placement();
                        if matches!(req.intent, IoIntent::Prefetch)
                            && let Some(budget) = &self.budget
                            && !budget.allows_prefetch_for(req.target.read.len(), placement)
                        {
                            continue;
                        }

                        let norm_read = demand.normalize_read(req.target.read);
                        let req_align = norm_read.alignment();
                        let d_key: DemandKey = (norm_read, placement);

                        let Demand {
                            in_flight_count,
                            entries,
                            wanted_ranges,
                            wanted_sorted,
                            seeds,
                            gap_slabs,
                            ..
                        } = &mut *demand;

                        if let Some(entry) = entries.get_mut(&d_key) {
                            if req_align > entry.alignment {
                                entry.alignment = req_align;
                                if has_coalesce
                                    && let ByteRead::Range { offset, len, .. } = norm_read
                                    && matches!(entry.state, EntryState::Wanted { .. })
                                {
                                    *wanted_sorted = false;
                                    wanted_ranges.push((placement, offset, len, entry.alignment));
                                }
                            }

                            if req.scope_retain() && !entry.shared_scopes.contains(&scope_id) {
                                entry.shared_scopes.push(scope_id);
                            }

                            match &mut entry.state {
                                EntryState::Held { buffer, .. } => {
                                    if req.intent.delivers_completion() {
                                        let buf_clone = buffer.clone();
                                        let should_evict_held = entry.shared_scopes.is_empty()
                                            && (entry.retainers.is_empty()
                                                || (entry.retainers.len() == 1
                                                    && entry.retainers[0] == scope_id));
                                        if should_evict_held {
                                            if placement == MemoryPlacement::Host {
                                                self.held_host_bytes
                                                    .0
                                                    .fetch_sub(buf_clone.len(), Ordering::Relaxed);
                                            }
                                            let _ = entries.remove(&d_key);
                                        } else {
                                            entry.retainers.retain(|s| *s != scope_id);
                                        }
                                        immediate_hits.push((
                                            req.request_id,
                                            batch_opt.take(),
                                            Ok(buf_clone),
                                        ));
                                    } else if !entry.retainers.contains(&scope_id) {
                                        entry.retainers.push(scope_id);
                                    }
                                }
                                EntryState::InFlight { .. } => {
                                    if req.intent.delivers_completion() {
                                        let sink = match batch_opt.take() {
                                            Some((batch, slot)) => {
                                                CompletionSink::Batch { batch, slot }
                                            }
                                            None => {
                                                CompletionSink::Inbox(Arc::clone(&session.inbox))
                                            }
                                        };
                                        entry.fetches.push(FetchWaiter {
                                            session_id,
                                            scope_id,
                                            request_id: req.request_id,
                                            sink,
                                        });
                                    } else if !entry.retainers.contains(&scope_id) {
                                        entry.retainers.push(scope_id);
                                    }
                                }
                                EntryState::Wanted { seed_key } => {
                                    if req.intent.delivers_completion() {
                                        let sink = match batch_opt.take() {
                                            Some((batch, slot)) => {
                                                CompletionSink::Batch { batch, slot }
                                            }
                                            None => {
                                                CompletionSink::Inbox(Arc::clone(&session.inbox))
                                            }
                                        };
                                        entry.fetches.push(FetchWaiter {
                                            session_id,
                                            scope_id,
                                            request_id: req.request_id,
                                            sink,
                                        });
                                    } else if !entry.retainers.contains(&scope_id) {
                                        entry.retainers.push(scope_id);
                                    }

                                    if let Some(new_prio) = req.intent.seed_priority() {
                                        let should_upgrade = match *seed_key {
                                            None => true,
                                            Some((old_prio, _)) => new_prio < old_prio,
                                        };
                                        if should_upgrade {
                                            let seq = self
                                                .next_seed_seq
                                                .0
                                                .fetch_add(1, Ordering::Relaxed);
                                            let key = (new_prio, seq);
                                            seeds[new_prio as usize].push_back((seq, d_key));
                                            *seed_key = Some(key);
                                            shard_has_seeds =
                                                *in_flight_count < shard.spec.concurrency;
                                        }
                                    }
                                }
                            }
                        } else {
                            // Fast path: check recently completed coalesced gap slabs before
                            // issuing a second physical read over bytes already read in Wave 1!
                            if req.intent.delivers_completion()
                                && let ByteRead::Range {
                                    offset,
                                    len,
                                    alignment,
                                } = norm_read
                                && let Some(end) = offset.checked_add(u64::from(len))
                                && let Some(slab) = gap_slabs.iter().rev().find(|s| {
                                    s.placement == placement && s.offset <= offset && end <= s.end
                                })
                            {
                                let rel_start =
                                    usize::try_from(offset - slab.offset).unwrap_or(0);
                                let rel_end = rel_start.saturating_add(len as usize);
                                if rel_end <= slab.buffer.len() {
                                    let detach = DetachPolicy::should_detach(
                                        len as usize,
                                        slab.buffer.len(),
                                    );
                                    let sliced = DetachPolicy::slice_handle(
                                        &slab.buffer,
                                        rel_start..rel_end,
                                        alignment,
                                        detach,
                                    );
                                    immediate_hits.push((
                                        req.request_id,
                                        batch_opt.take(),
                                        Ok(sliced),
                                    ));
                                    continue;
                                }
                            }

                            let seed_key = req.intent.seed_priority().map(|prio| {
                                let seq = self.next_seed_seq.0.fetch_add(1, Ordering::Relaxed);
                                let key = (prio, seq);
                                seeds[prio as usize].push_back((seq, d_key));
                                shard_has_seeds = *in_flight_count < shard.spec.concurrency;
                                key
                            });

                            let mut fetches = SmallVec::new();
                            let mut retainers = SmallVec::new();
                            let mut shared_scopes = SmallVec::new();
                            if req.scope_retain() {
                                shared_scopes.push(scope_id);
                            }
                            if req.intent.delivers_completion() {
                                let sink = match batch_opt.take() {
                                    Some((batch, slot)) => CompletionSink::Batch { batch, slot },
                                    None => CompletionSink::Inbox(Arc::clone(&session.inbox)),
                                };
                                fetches.push(FetchWaiter {
                                    session_id,
                                    scope_id,
                                    request_id: req.request_id,
                                    sink,
                                });
                            } else {
                                retainers.push(scope_id);
                            }

                            if has_coalesce && let ByteRead::Range { offset, len, .. } = norm_read {
                                if let Some(&(last_plc, last_off, last_len, _)) =
                                    wanted_ranges.last()
                                    && (placement, offset, len) < (last_plc, last_off, last_len)
                                {
                                    *wanted_sorted = false;
                                }
                                wanted_ranges.push((placement, offset, len, req_align));
                            }

                            entries.insert(
                                d_key,
                                DemandEntry {
                                    alignment: req_align,
                                    state: EntryState::Wanted { seed_key },
                                    fetches,
                                    retainers,
                                    shared_scopes,
                                },
                            );
                        }
                    }
                }

                if shard_has_seeds {
                    self.enqueue_formable(shard);
                    newly_formable = true;
                }
            }

            session.flushing.clear();

            for (req_id, batch_slot, res) in immediate_hits {
                session.deliver_immediate(req_id, batch_slot, res);
            }
        }

        if newly_formable {
            let _ = self.driver_queue.notify_all();
        }
    }

    /// Pulls up to `max` coalesced [`PhysicalRead`]s ready for execution, respecting per-object
    /// concurrency, global `IoLimits::concurrency`, and `IoLimits::in_flight_bytes` (with Pioneer
    /// priority ordering `(Priority::{Pioneer, Demand, Prefetch}, seq)`).
    pub fn take_reads(&self, max: usize, out: &mut Vec<PhysicalRead>) -> usize {
        if max == 0 || self.formable_len.0.load(Ordering::Acquire) == 0 {
            return 0;
        }
        struct FormingGuard<'a>(&'a AtomicUsize);
        impl Drop for FormingGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }
        self.forming_reads.0.fetch_add(1, Ordering::AcqRel);
        let _forming = FormingGuard(&self.forming_reads.0);

        let start_len = out.len();
        let mut spins_remaining = self.formable_len.0.load(Ordering::Acquire);
        let mut rejected_inboxes: SmallVec<[(SessionId, Arc<SessionInbox>, Vec<Completion>); 1]> =
            SmallVec::new();
        let mut rejected_batches: SmallVec<
            [(
                usize,
                ReadBatch,
                Vec<(BatchSlotId, SharedVortexResult<BufferHandle>)>,
            ); 1],
        > = SmallVec::new();

        while out.len() - start_len < max && spins_remaining > 0 {
            spins_remaining -= 1;

            if self.in_flight_reads.0.load(Ordering::Acquire) >= self.limits.concurrency {
                break;
            }

            let Some(shard) = self.pop_formable() else {
                break;
            };

            let mut requeue = false;
            {
                let mut demand = shard.demand.lock();
                while out.len() - start_len < max
                    && demand.in_flight_count < shard.spec.concurrency
                    && self.in_flight_reads.0.load(Ordering::Acquire) < self.limits.concurrency
                {
                    let Some((prio, seq, seed_key)) = demand.peek_seed() else {
                        break;
                    };
                    let (seed_read, seed_placement) = seed_key;

                    // Check BDP byte limit (allow `Pioneer` or first read when `in_flight_reads == 0` through!).
                    if self.limits.in_flight_bytes > 0
                        && prio != Priority::Pioneer
                        && self.in_flight_reads.0.load(Ordering::Acquire) > 0
                        && self
                            .in_flight_bytes
                            .0
                            .load(Ordering::Acquire)
                            .saturating_add(seed_read.len())
                            > self.limits.in_flight_bytes
                    {
                        requeue = true;
                        break;
                    }

                    demand.pop_seed_front(prio);

                    let Some(seed_entry) = demand.entries.get(&seed_key) else {
                        continue;
                    };
                    if !matches!(seed_entry.state, EntryState::Wanted { .. }) {
                        continue;
                    }
                    let seed_align = seed_entry.alignment;

                    // Reserve-Before-Dispatch for Device VRAM budgets (and Host RAM budgets when
                    // `SegmentBudget::reserves_host_io()` is enabled, e.g. `ScandalRuntime` / `HostMemoryAccountant`)!
                    let seed_has_fetchers = !seed_entry.fetches.is_empty();
                    let mut budget_reserved = false;
                    let mut was_overshoot = false;
                    let seed_len_bytes = seed_read.len();
                    let enforce_host_budget = matches!(seed_placement, MemoryPlacement::Host)
                        && self
                            .budget
                            .as_ref()
                            .is_some_and(SegmentBudget::reserves_host_io);

                    if enforce_host_budget && let Some(budget) = &self.budget {
                        let allow_overshoot = (prio != Priority::Prefetch || seed_has_fetchers)
                            && self.in_flight_reads.0.load(Ordering::Acquire) == 0
                            && budget.in_use_bytes() == 0;
                        let mut reserve_res =
                            budget.try_reserve_host_checked(seed_len_bytes, allow_overshoot);
                        if !matches!(reserve_res, Ok(true)) && budget.external_cached_bytes() > 0 {
                            let _ = self.evict_held_host_across_shards(
                                shard.id,
                                &mut demand,
                                seed_len_bytes,
                            );
                            reserve_res =
                                budget.try_reserve_host_checked(seed_len_bytes, allow_overshoot);
                        }
                        match reserve_res {
                            Ok(true) => {
                                budget_reserved = true;
                                was_overshoot = seed_len_bytes > budget.capacity_bytes();
                            }
                            Ok(false) => {
                                if prio == Priority::Prefetch && !seed_has_fetchers {
                                    if let Some(ent) = demand.entries.get_mut(&seed_key) {
                                        if ent.fetches.is_empty()
                                            && ent.retainers.is_empty()
                                            && ent.shared_scopes.is_empty()
                                        {
                                            demand.entries.remove(&seed_key);
                                            demand.wanted_ranges.retain(|&(p, o, l, _)| {
                                                (ByteRead::range(o, l), p) != seed_key
                                            });
                                        } else {
                                            ent.state = EntryState::Wanted { seed_key: None };
                                        }
                                    }
                                    continue;
                                }
                                demand.seeds[prio as usize].push_front((seq, seed_key));
                                requeue = true;
                                break;
                            }
                            Err(err) => {
                                let shared_err: SharedVortexResult<BufferHandle> =
                                    Err(Arc::new(err));
                                if let Some(mut ent) = demand.entries.remove(&seed_key) {
                                    demand.wanted_ranges.retain(|&(p, o, l, _)| {
                                        (ByteRead::range(o, l), p) != seed_key
                                    });
                                    Self::queue_rejected_fetches(
                                        &mut ent,
                                        &shared_err,
                                        &mut rejected_inboxes,
                                        &mut rejected_batches,
                                    );
                                }
                                continue;
                            }
                        }
                    } else if let MemoryPlacement::Device(dev) = seed_placement
                        && let Some(budget) = &self.budget
                        && budget.device_capacity_bytes(dev).is_some()
                    {
                        let allow_overshoot = (prio != Priority::Prefetch || seed_has_fetchers)
                            && budget.device_in_use_bytes(dev) == 0;
                        if budget.try_reserve_for(seed_len_bytes, seed_placement) {
                            budget_reserved = true;
                        } else if allow_overshoot {
                            budget.force_reserve_for(seed_len_bytes, seed_placement);
                            budget_reserved = true;
                            was_overshoot = true;
                        } else if prio == Priority::Prefetch && !seed_has_fetchers {
                            // Fire-and-forget speculative `Prefetch` never blocks or overshoots: demote or drop.
                            if let Some(ent) = demand.entries.get_mut(&seed_key) {
                                if ent.fetches.is_empty()
                                    && ent.retainers.is_empty()
                                    && ent.shared_scopes.is_empty()
                                {
                                    demand.entries.remove(&seed_key);
                                    demand.wanted_ranges.retain(|&(p, o, l, _)| {
                                        (ByteRead::range(o, l), p) != seed_key
                                    });
                                } else {
                                    ent.state = EntryState::Wanted { seed_key: None };
                                }
                            }
                            continue;
                        } else {
                            // Re-push seed at front of its priority ring and defer until active Device reads complete!
                            demand.seeds[prio as usize].push_front((seq, seed_key));
                            requeue = true;
                            break;
                        }
                    }

                    let coalesce_for_read = if budget_reserved {
                        if was_overshoot {
                            budget_release_if(
                                &self.budget,
                                seed_len_bytes,
                                seed_placement,
                                &mut budget_reserved,
                            );
                            None
                        } else if enforce_host_budget && let Some(budget) = &self.budget {
                            budget.release_for(seed_len_bytes, seed_placement);
                            budget_reserved = false;
                            let cap = budget.capacity_bytes();
                            let used = budget.total_bytes();
                            let free = cap.saturating_sub(used).max(seed_len_bytes);
                            shard.spec.coalesce.map(|c| CoalesceConfig {
                                max_size: c.max_size.min(free as u64),
                                ..c
                            })
                        } else if let MemoryPlacement::Device(dev) = seed_placement
                            && let Some(budget) = &self.budget
                            && let Some(cap) = budget.device_capacity_bytes(dev)
                        {
                            budget.release_for(seed_len_bytes, seed_placement);
                            budget_reserved = false;
                            let used = budget
                                .device_in_use_bytes(dev)
                                .saturating_add(budget.device_cached_bytes(dev));
                            let free = cap.saturating_sub(used).max(seed_len_bytes);
                            shard.spec.coalesce.map(|c| CoalesceConfig {
                                max_size: c.max_size.min(free as u64),
                                ..c
                            })
                        } else {
                            shard.spec.coalesce
                        }
                    } else {
                        shard.spec.coalesce
                    };

                    let (mut phys_byte_read, mut members) = match seed_read {
                        ByteRead::Range { offset, len, .. } => demand.plan_coalesced_range(
                            seed_placement,
                            offset,
                            len,
                            seed_align,
                            coalesce_for_read,
                        ),
                        ByteRead::Suffix { len } => (ByteRead::Suffix { len }, vec![seed_key]),
                    };

                    let mut phys_bytes = phys_byte_read.len();
                    if enforce_host_budget
                        && let Some(budget) = &self.budget
                        && !budget_reserved
                    {
                        let allow_overshoot = (prio != Priority::Prefetch || seed_has_fetchers)
                            && self.in_flight_reads.0.load(Ordering::Acquire) == 0
                            && budget.in_use_bytes() == 0;
                        let mut phys_res =
                            budget.try_reserve_host_checked(phys_bytes, allow_overshoot);
                        if !matches!(phys_res, Ok(true)) && budget.external_cached_bytes() > 0 {
                            let _ = self.evict_held_host_across_shards(
                                shard.id,
                                &mut demand,
                                phys_bytes,
                            );
                            phys_res = budget.try_reserve_host_checked(phys_bytes, allow_overshoot);
                        }
                        match phys_res {
                            Ok(true) => {
                                budget_reserved = true;
                            }
                            Ok(false) | Err(_) if members.len() > 1 => {
                                // Coalesced range exceeded external accountant; fall back to uncoalesced seed
                                // (leaving all non-seed neighbors untouched in `EntryState::Wanted` + `wanted_ranges`!).
                                phys_byte_read = seed_read;
                                members = vec![seed_key];
                                phys_bytes = seed_len_bytes;
                                match budget.try_reserve_host_checked(phys_bytes, allow_overshoot) {
                                    Ok(true) => budget_reserved = true,
                                    Ok(false) => {
                                        demand.seeds[prio as usize].push_front((seq, seed_key));
                                        requeue = true;
                                        break;
                                    }
                                    Err(err) => {
                                        let shared_err: SharedVortexResult<BufferHandle> =
                                            Err(Arc::new(err));
                                        if let Some(mut ent) = demand.entries.remove(&seed_key) {
                                            demand.wanted_ranges.retain(|&(p, o, l, _)| {
                                                (ByteRead::range(o, l), p) != seed_key
                                            });
                                            Self::queue_rejected_fetches(
                                                &mut ent,
                                                &shared_err,
                                                &mut rejected_inboxes,
                                                &mut rejected_batches,
                                            );
                                        }
                                        continue;
                                    }
                                }
                            }
                            Ok(false) => {
                                demand.seeds[prio as usize].push_front((seq, seed_key));
                                requeue = true;
                                break;
                            }
                            Err(err) => {
                                let shared_err: SharedVortexResult<BufferHandle> =
                                    Err(Arc::new(err));
                                if let Some(mut ent) = demand.entries.remove(&seed_key) {
                                    demand.wanted_ranges.retain(|&(p, o, l, _)| {
                                        (ByteRead::range(o, l), p) != seed_key
                                    });
                                    Self::queue_rejected_fetches(
                                        &mut ent,
                                        &shared_err,
                                        &mut rejected_inboxes,
                                        &mut rejected_batches,
                                    );
                                }
                                continue;
                            }
                        }
                    } else if let MemoryPlacement::Device(dev) = seed_placement
                        && let Some(budget) = &self.budget
                        && budget.device_capacity_bytes(dev).is_some()
                        && !budget_reserved
                    {
                        if was_overshoot {
                            budget.force_reserve_for(phys_bytes, seed_placement);
                            budget_reserved = true;
                        } else if budget.try_reserve_for(phys_bytes, seed_placement) {
                            budget_reserved = true;
                        } else {
                            budget.force_reserve_for(phys_bytes, seed_placement);
                            budget_reserved = true;
                        }
                    }

                    let read_seq = demand.next_read_seq;
                    demand.next_read_seq = demand.next_read_seq.wrapping_add(1);
                    let phys_id = PhysicalReadId::pack(shard.id, read_seq);

                    demand.commit_coalesced_members(&members, phys_id);

                    demand.in_flight_count += 1;
                    demand.in_flight.insert(
                        read_seq,
                        InFlightGroup {
                            physical_read: phys_byte_read,
                            placement: seed_placement,
                            byte_len: phys_bytes,
                            budget_reserved,
                            members,
                        },
                    );

                    self.in_flight_reads.0.fetch_add(1, Ordering::AcqRel);
                    self.in_flight_bytes
                        .0
                        .fetch_add(phys_bytes, Ordering::AcqRel);

                    out.push(PhysicalRead {
                        id: phys_id,
                        object: shard.id,
                        identity: shard.spec.identity.clone(),
                        read: phys_byte_read,
                        priority: prio,
                        placement: seed_placement,
                    });
                }

                if demand.has_seeds() && demand.in_flight_count < shard.spec.concurrency {
                    requeue = true;
                }
            }

            if requeue {
                self.enqueue_formable(&shard);
            }
        }

        for (_, batch, mut slots) in rejected_batches {
            batch.complete_slots(&mut slots);
        }
        for (_, inbox, mut completions) in rejected_inboxes {
            inbox.deliver_batch(&mut completions);
        }

        out.len() - start_len
    }

    fn queue_rejected_fetches(
        entry: &mut DemandEntry,
        shared_err: &SharedVortexResult<BufferHandle>,
        per_session_deliveries: &mut SmallVec<[(SessionId, Arc<SessionInbox>, Vec<Completion>); 1]>,
        per_batch_deliveries: &mut SmallVec<
            [(
                usize,
                ReadBatch,
                Vec<(BatchSlotId, SharedVortexResult<BufferHandle>)>,
            ); 1],
        >,
    ) {
        for fw in entry.fetches.drain(..) {
            match fw.sink {
                CompletionSink::Inbox(inbox) => {
                    if let Some((_, _, list)) = per_session_deliveries
                        .iter_mut()
                        .find(|(sid, _, _)| *sid == fw.session_id)
                    {
                        list.push(Completion {
                            request_id: fw.request_id,
                            result: shared_err.clone(),
                        });
                    } else {
                        per_session_deliveries.push((
                            fw.session_id,
                            inbox,
                            vec![Completion {
                                request_id: fw.request_id,
                                result: shared_err.clone(),
                            }],
                        ));
                    }
                }
                CompletionSink::Batch { batch, slot } => {
                    let b_addr = batch.ptr_addr();
                    if let Some((_, _, slots)) = per_batch_deliveries
                        .iter_mut()
                        .find(|(addr, _, _)| *addr == b_addr)
                    {
                        slots.push((slot, shared_err.clone()));
                    } else {
                        per_batch_deliveries.push((
                            b_addr,
                            batch,
                            vec![(slot, shared_err.clone())],
                        ));
                    }
                }
            }
        }
    }

    /// Completes an in-flight [`PhysicalReadId`], slicing member ranges with **Detach-on-Retain**
    /// (`slice_len * 4 < parent_len`, `R4`, `S9`) when retaining into `EntryState::Held` and
    /// delivering completions in batched per-session calls (`R12`, `S2`).
    pub fn complete(&self, id: PhysicalReadId, result: SharedVortexResult<ReadResult>) {
        let object_id = id.object();
        let read_seq = id.read_seq();

        let Some(shard) = self.registry.read().by_id.get(&object_id).cloned() else {
            return;
        };

        // Keep `has_pending_io()` true across slicing + completion delivery so no concurrent
        // worker observes `in_flight_reads == 0` before its batch/inbox waiter has been woken.
        struct CompletingGuard<'a>(&'a AtomicUsize);
        impl Drop for CompletingGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }
        self.forming_reads.0.fetch_add(1, Ordering::AcqRel);
        let _completing = CompletingGuard(&self.forming_reads.0);

        let mut per_session_deliveries: SmallVec<
            [(SessionId, Arc<SessionInbox>, Vec<Completion>); 2],
        > = SmallVec::new();
        let mut per_batch_deliveries: SmallVec<
            [(
                usize,
                ReadBatch,
                Vec<(BatchSlotId, SharedVortexResult<BufferHandle>)>,
            ); 2],
        > = SmallVec::new();
        let mut become_formable = false;

        {
            let mut demand = shard.demand.lock();
            let Some(group) = demand.in_flight.remove(&read_seq) else {
                return;
            };

            demand.in_flight_count = demand.in_flight_count.saturating_sub(1);
            self.in_flight_reads.0.fetch_sub(1, Ordering::AcqRel);
            self.in_flight_bytes
                .0
                .fetch_sub(group.byte_len, Ordering::AcqRel);
            if group.budget_reserved
                && let Some(budget) = &self.budget
            {
                budget.release_for(group.byte_len, group.placement);
            }

            if let Ok(read_ok) = &result
                && let Some(discovered_len) = read_ok.object_len
            {
                demand.object_len = Some(discovered_len);
            }

            let parent_len = match &result {
                Ok(r) => r.bytes.len(),
                Err(_) => 0,
            };
            // Only copy-detach retained slices when total retained bytes across this `PhysicalRead`
            // are sparse relative to `parent_len` (`S9`: a 4 KiB retained slice never pins a 14 MiB
            // buffer), while dense coalesced `Prefetch` waves slice zero-copy without memcpying!
            let total_retained_bytes: usize = group
                .members
                .iter()
                .filter_map(|k| {
                    let entry = demand.entries.get(k)?;
                    let retained = !entry.shared_scopes.is_empty()
                        || entry
                            .retainers
                            .iter()
                            .any(|s| !entry.fetches.iter().any(|fw| fw.scope_id == *s));
                    retained.then_some(k.0.len())
                })
                .fold(0usize, usize::saturating_add);
            let detach_retained = DetachPolicy::should_detach(total_retained_bytes, parent_len);

            let member_count_hint = group.members.len();
            let mut member_useful_bytes = 0usize;
            let mut slab_scopes: SmallVec<[ScopeId; 2]> = SmallVec::new();
            let mut slab_sessions: SmallVec<[SessionId; 2]> = SmallVec::new();
            for member_key in group.members {
                let (member_read, member_placement) = member_key;
                member_useful_bytes = member_useful_bytes.saturating_add(member_read.len());
                let Some(mut entry) = demand.entries.remove(&member_key) else {
                    continue;
                };
                for fw in &entry.fetches {
                    if !slab_scopes.contains(&fw.scope_id) {
                        slab_scopes.push(fw.scope_id);
                    }
                    if !slab_sessions.contains(&fw.session_id) {
                        slab_sessions.push(fw.session_id);
                    }
                }
                for &sc in &entry.retainers {
                    if !slab_scopes.contains(&sc) {
                        slab_scopes.push(sc);
                    }
                }
                for &sc in &entry.shared_scopes {
                    if !slab_scopes.contains(&sc) {
                        slab_scopes.push(sc);
                    }
                }

                // Prune any one-shot retainers that also fetched in this wave; retain in `Held` if
                // any non-fetching retainer scopes OR multi-consumer `shared_scopes` remain!
                for fw in &entry.fetches {
                    entry.retainers.retain(|s| *s != fw.scope_id);
                }
                let retain_in_held =
                    !entry.retainers.is_empty() || !entry.shared_scopes.is_empty();

                let member_result: SharedVortexResult<BufferHandle> = match &result {
                    Ok(read_ok) => Self::slice_member(
                        &read_ok.bytes,
                        group.physical_read,
                        member_read,
                        entry.alignment,
                        parent_len,
                        retain_in_held && detach_retained,
                    ),
                    Err(err) => Err(Arc::clone(err)),
                };

                for fw in entry.fetches.drain(..) {
                    match fw.sink {
                        CompletionSink::Inbox(inbox) => {
                            if let Some((_, _, list)) = per_session_deliveries
                                .iter_mut()
                                .find(|(sid, _, _)| *sid == fw.session_id)
                            {
                                list.push(Completion {
                                    request_id: fw.request_id,
                                    result: member_result.clone(),
                                });
                            } else {
                                let mut list = Vec::with_capacity(member_count_hint);
                                list.push(Completion {
                                    request_id: fw.request_id,
                                    result: member_result.clone(),
                                });
                                per_session_deliveries.push((fw.session_id, inbox, list));
                            }
                        }
                        CompletionSink::Batch { batch, slot } => {
                            let b_addr = batch.ptr_addr();
                            if let Some((_, _, slots)) = per_batch_deliveries
                                .iter_mut()
                                .find(|(addr, _, _)| *addr == b_addr)
                            {
                                slots.push((slot, member_result.clone()));
                            } else {
                                let mut slots = Vec::with_capacity(member_count_hint);
                                slots.push((slot, member_result.clone()));
                                per_batch_deliveries.push((b_addr, batch, slots));
                            }
                        }
                    }
                }

                // Retain in `EntryState::Held` if an active `Announce`/`Prefetch` or `shared_scopes`
                // scope still wants it AND `SegmentBudget` allows caching (reclaiming older cached
                // entries on Host if needed, with Detach-on-Retain already applied!).
                if retain_in_held && let Ok(detached_buf) = member_result {
                    let buf_len = detached_buf.len();
                    let permit = match &self.budget {
                        Some(budget) => {
                            let mut p =
                                budget.try_reserve_cached_external_for(buf_len, member_placement);
                            if p.is_none() && member_placement == MemoryPlacement::Host {
                                let (freed, freed_slabs) = demand.evict_held_host_bytes(buf_len);
                                if freed_slabs > 0 {
                                    self.gap_slab_bytes
                                        .0
                                        .fetch_sub(freed_slabs, Ordering::Relaxed);
                                }
                                let freed_held = freed.saturating_sub(freed_slabs);
                                if freed_held > 0 {
                                    self.held_host_bytes
                                        .0
                                        .fetch_sub(freed_held, Ordering::Relaxed);
                                }
                                if freed > 0 {
                                    p = budget
                                        .try_reserve_cached_external_for(buf_len, member_placement);
                                }
                            }
                            p
                        }
                        None => None,
                    };
                    if self.budget.is_none() || permit.is_some() {
                        if member_placement == MemoryPlacement::Host {
                            self.held_host_bytes.0.fetch_add(buf_len, Ordering::Relaxed);
                        }
                        entry.state = EntryState::Held {
                            buffer: detached_buf,
                            _permit: permit,
                        };
                        demand.entries.insert(member_key, entry);
                    }
                }
            }

            // Retain recently completed coalesced Host reads that actually bridged inter-member
            // gaps so follow-up waves (e.g. `Dict` codes or projected columns lying inside the
            // gap) hit RAM in 0 syscalls instead of re-reading the same byte range!
            if let Ok(read_ok) = &result
                && group.placement == MemoryPlacement::Host
                && !slab_scopes.is_empty()
                && read_ok.bytes.len() > member_useful_bytes
                && let ByteRead::Range { offset, .. } = group.physical_read
                && let Some(end) = offset.checked_add(read_ok.bytes.len() as u64)
            {
                // Reclaim superseded earlier slabs owned ONLY by the same `SessionId`(s) behind
                // this sequential frontier (keeping the most recent prior slab per session so
                // double-buffered Wave N+1 completing never evicts Wave N's active slab, and
                // sibling workers sharing `Scan::io_scope` never evict each other's slabs!).
                let mut reclaimed_slab_bytes = 0usize;
                if !slab_sessions.is_empty() {
                    let mut kept_prior_for_session = false;
                    let mut idx = demand.gap_slabs.len();
                    while idx > 0 {
                        idx -= 1;
                        let same_session_behind = {
                            let s = &demand.gap_slabs[idx];
                            s.placement == group.placement
                                && s.end <= offset
                                && !s.sessions.is_empty()
                                && s.sessions.iter().all(|sid| slab_sessions.contains(sid))
                        };
                        if same_session_behind {
                            if !kept_prior_for_session {
                                kept_prior_for_session = true;
                            } else if let Some(evicted) = demand.gap_slabs.remove(idx) {
                                reclaimed_slab_bytes =
                                    reclaimed_slab_bytes.saturating_add(evicted.buffer.len());
                            }
                        }
                    }
                }
                if reclaimed_slab_bytes > 0 {
                    self.gap_slab_bytes
                        .0
                        .fetch_sub(reclaimed_slab_bytes, Ordering::Relaxed);
                }

                let slab_len = read_ok.bytes.len();
                let (can_keep, permit) = match &self.budget {
                    Some(budget) => {
                        let p =
                            budget.try_reserve_cached_external_for(slab_len, MemoryPlacement::Host);
                        (p.is_some(), p)
                    }
                    None => {
                        while demand.gap_slabs.len() >= 2 {
                            if let Some(evicted) = demand.gap_slabs.pop_front() {
                                self.gap_slab_bytes
                                    .0
                                    .fetch_sub(evicted.buffer.len(), Ordering::Relaxed);
                            }
                        }
                        (true, None)
                    }
                };
                if can_keep {
                    self.gap_slab_bytes.0.fetch_add(slab_len, Ordering::Relaxed);
                    demand.gap_slabs.push_back(CoalescedSlab {
                        placement: group.placement,
                        offset,
                        end,
                        buffer: read_ok.bytes.clone(),
                        scopes: slab_scopes,
                        sessions: slab_sessions,
                        _permit: permit,
                    });
                }
            }

            if demand.has_seeds() && demand.in_flight_count < shard.spec.concurrency {
                become_formable = true;
            }
        }

        if become_formable {
            self.enqueue_formable(&shard);
            let _ = self.driver_queue.notify_all();
        } else if self.formable_len.0.load(Ordering::Acquire) > 0 {
            let _ = self.driver_queue.notify_all();
        }

        // Deliver batched completions outside ALL shard locks!
        for (_, batch, mut slots) in per_batch_deliveries {
            batch.complete_slots(&mut slots);
        }
        for (_, inbox, mut completions) in per_session_deliveries {
            inbox.deliver_batch(&mut completions);
        }
    }

    fn evict_held_host_across_shards(
        &self,
        current_id: ObjectId,
        current_demand: &mut Demand,
        target_bytes: usize,
    ) -> usize {
        let (mut freed, mut freed_slabs) = current_demand.evict_held_host_bytes(target_bytes);
        if freed < target_bytes {
            let reg = self.registry.read();
            for (&id, shard) in &reg.by_id {
                if id == current_id {
                    continue;
                }
                if let Some(mut sibling) = shard.demand.try_lock() {
                    let (f, fs) = sibling.evict_held_host_bytes(target_bytes - freed);
                    freed = freed.saturating_add(f);
                    freed_slabs = freed_slabs.saturating_add(fs);
                    if freed >= target_bytes {
                        break;
                    }
                }
            }
        }
        if freed_slabs > 0 {
            self.gap_slab_bytes
                .0
                .fetch_sub(freed_slabs, Ordering::Relaxed);
        }
        let freed_held = freed.saturating_sub(freed_slabs);
        if freed_held > 0 {
            self.held_host_bytes
                .0
                .fetch_sub(freed_held, Ordering::Relaxed);
        }
        freed
    }

    pub(crate) fn drop_scope(&self, scope_id: ScopeId, objects: &[ObjectId]) {
        let mut released_held = false;
        {
            let reg = self.registry.read();
            for &obj_id in objects {
                let Some(shard) = reg.by_id.get(&obj_id) else {
                    continue;
                };
                let mut demand = shard.demand.lock();
                let keys: Vec<DemandKey> = demand.entries.keys().copied().collect();
                let mut dropped_held_bytes = 0usize;
                for key in keys {
                    let (removed_held, freed_host) =
                        Self::release_scope_on_entry(&mut demand, key, scope_id);
                    released_held |= removed_held;
                    if freed_host > 0 {
                        dropped_held_bytes = dropped_held_bytes.saturating_add(freed_host);
                    }
                }
                if dropped_held_bytes > 0 {
                    self.held_host_bytes
                        .0
                        .fetch_sub(dropped_held_bytes, Ordering::Relaxed);
                }
                let mut dropped_slab_bytes = 0usize;
                demand.gap_slabs.retain_mut(|slab| {
                    slab.scopes.retain(|s| *s != scope_id);
                    let keep = !slab.scopes.is_empty();
                    if !keep {
                        dropped_slab_bytes = dropped_slab_bytes.saturating_add(slab.buffer.len());
                    }
                    keep
                });
                if dropped_slab_bytes > 0 {
                    self.gap_slab_bytes
                        .0
                        .fetch_sub(dropped_slab_bytes, Ordering::Relaxed);
                    released_held = true;
                }
            }
        }
        if released_held && self.formable_len.0.load(Ordering::Acquire) > 0 {
            let _ = self.driver_queue.notify_all();
        }
    }

    /// Releases `scope_id` from `key`, returning `(removed_held, freed_host_held_bytes)`.
    fn release_scope_on_entry(
        demand: &mut Demand,
        key: DemandKey,
        scope_id: ScopeId,
    ) -> (bool, usize) {
        let mut removed_held = false;
        let mut freed_host_held = 0usize;
        let should_remove = if let Some(entry) = demand.entries.get_mut(&key) {
            entry.retainers.retain(|s| *s != scope_id);
            entry.shared_scopes.retain(|s| *s != scope_id);
            entry.fetches.retain(|fw| fw.scope_id != scope_id);

            match &mut entry.state {
                EntryState::Held { buffer, .. } => {
                    let remove = entry.retainers.is_empty()
                        && entry.shared_scopes.is_empty()
                        && entry.fetches.is_empty();
                    if remove {
                        removed_held = true;
                        if key.1 == MemoryPlacement::Host {
                            freed_host_held = buffer.len();
                        }
                    }
                    remove
                }
                EntryState::Wanted { seed_key } => {
                    if entry.retainers.is_empty()
                        && entry.shared_scopes.is_empty()
                        && entry.fetches.is_empty()
                    {
                        let _ = seed_key.take();
                        true
                    } else {
                        false
                    }
                }
                EntryState::InFlight { .. } => false,
            }
        } else {
            false
        };

        if should_remove {
            let (read_part, plc_part) = key;
            if let ByteRead::Range { offset, len, .. } = read_part {
                demand.ensure_wanted_sorted();
                if let Ok(pos) = demand
                    .wanted_ranges
                    .binary_search_by_key(&(plc_part, offset, len), |&(p, o, l, _)| (p, o, l))
                {
                    demand.wanted_ranges.remove(pos);
                }
            }
            let _ = demand.entries.remove(&key);
        }
        (removed_held, freed_host_held)
    }

    fn slice_member(
        parent: &BufferHandle,
        phys_read: ByteRead,
        member: ByteRead,
        alignment: Alignment,
        parent_len: usize,
        retain_detached: bool,
    ) -> SharedVortexResult<BufferHandle> {
        match (phys_read, member) {
            (
                ByteRead::Range {
                    offset: phys_off, ..
                },
                ByteRead::Range {
                    offset: mem_off,
                    len: mem_len,
                    ..
                },
            ) => {
                let rel_start = usize::try_from(mem_off.saturating_sub(phys_off)).unwrap_or(0);
                let rel_end = rel_start.saturating_add(mem_len as usize);
                if rel_end > parent_len {
                    return Err(Arc::new(vortex_err!(
                        "Short physical read: needed {}..{}, got {} bytes",
                        rel_start,
                        rel_end,
                        parent_len
                    )));
                }
                Ok(DetachPolicy::slice_handle(
                    parent,
                    rel_start..rel_end,
                    alignment,
                    retain_detached,
                ))
            }
            (ByteRead::Suffix { .. }, ByteRead::Suffix { len }) => {
                let req_len = (len as usize).min(parent_len);
                let start = parent_len - req_len;
                Ok(DetachPolicy::slice_handle(
                    parent,
                    start..parent_len,
                    alignment,
                    retain_detached,
                ))
            }
            _ => Err(Arc::new(vortex_err!(
                "Mismatched physical {:?} vs member {:?}",
                phys_read,
                member
            ))),
        }
    }

    fn enqueue_formable(&self, shard: &Arc<ObjectShard>) {
        if !shard.queued_in_formable.swap(true, Ordering::AcqRel) {
            self.formable.lock().push_back(Arc::clone(shard));
            self.formable_len.0.fetch_add(1, Ordering::Release);
        }
    }

    fn pop_formable(&self) -> Option<Arc<ObjectShard>> {
        let shard = self.formable.lock().pop_front()?;
        self.formable_len.0.fetch_sub(1, Ordering::AcqRel);
        shard.queued_in_formable.store(false, Ordering::Release);
        Some(shard)
    }
}

#[inline]
fn budget_release_if(
    budget: &Option<SegmentBudget>,
    bytes: usize,
    placement: MemoryPlacement,
    reserved: &mut bool,
) {
    if *reserved {
        if let Some(b) = budget {
            b.release_for(bytes, placement);
        }
        *reserved = false;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{RawWaker, RawWakerVTable, Waker};

    use vortex_array::buffer::BufferHandle;
    use vortex_buffer::{Alignment, ByteBuffer};

    use crate::budget::SegmentBudget;

    use super::super::object::{ObjectIdentity, ObjectSpec};
    use super::super::read_batch::{ReadBatchBuilder, ReadBatchStep};
    use super::super::types::{
        ByteRead, CoalesceConfig, IoIntent, IoLimits, Priority, ReadResult, ReadTarget,
    };
    use super::IoScheduler;

    struct CountWaker;
    impl CountWaker {
        fn build(c: &Arc<AtomicUsize>) -> Waker {
            let raw = Arc::into_raw(Arc::clone(c)).cast::<()>();
            unsafe { Waker::from_raw(RawWaker::new(raw, &Self::VTABLE)) }
        }
        const VTABLE: RawWakerVTable = RawWakerVTable::new(
            |p| {
                let a = unsafe { Arc::from_raw(p.cast::<AtomicUsize>()) };
                let c = Arc::clone(&a);
                std::mem::forget(a);
                RawWaker::new(Arc::into_raw(c).cast::<()>(), &Self::VTABLE)
            },
            |p| {
                let a = unsafe { Arc::from_raw(p.cast::<AtomicUsize>()) };
                a.fetch_add(1, Ordering::SeqCst);
            },
            |p| {
                let a = unsafe { Arc::from_raw(p.cast::<AtomicUsize>()) };
                a.fetch_add(1, Ordering::SeqCst);
                std::mem::forget(a);
            },
            |p| {
                let _ = unsafe { Arc::from_raw(p.cast::<AtomicUsize>()) };
            },
        );
    }

    #[test]
    fn pioneer_priority_beats_prefetch_and_announce_coalesces_with_detach_on_retain() {
        let budget = SegmentBudget::new(64 * 1024 * 1024);
        let sched = Arc::new(IoScheduler::new(
            IoLimits::new(64 * 1024 * 1024, 16),
            Some(budget.clone()),
        ));

        let obj_a = sched.register(ObjectSpec::new(
            ObjectIdentity::named("s3://bucket/part-a.vortex"),
            1, // Concurrency = 1 on obj_a so seed priority strictly determines which read goes first!
            Some(CoalesceConfig::new(2 * 1024 * 1024, 16 * 1024 * 1024)),
            Some(64 * 1024 * 1024),
        ));

        let scope = sched.scope();
        let mut session = sched.session(&scope);

        // 1. Submit low-priority Prefetch first at offset 32 MiB, then sibling Announce at 4 KiB,
        //    then Pioneer Fetch at 0..4 KiB + distant Fetch at 16 MiB - 4 KiB (coalescing 16 MiB span!).
        let _ = session.submit(
            ReadTarget::new(obj_a, ByteRead::range(32 * 1024 * 1024, 4096)),
            IoIntent::Prefetch,
        );
        let announced_target = ReadTarget::new(
            obj_a,
            ByteRead::range_aligned(4096, 4096, Alignment::new(64)),
        );
        let _ = session.submit(announced_target, IoIntent::Announce);
        let fetch_pioneer = session.submit(
            ReadTarget::new(obj_a, ByteRead::range(0, 4096)),
            IoIntent::Fetch(Priority::Pioneer),
        );
        // Bridge intermediate ranges within 2 MiB gap up to 16 MiB so coalesced read is 16 MiB!
        for step_mb in 1..8u64 {
            let _ = session.submit(
                ReadTarget::new(
                    obj_a,
                    ByteRead::range(step_mb * 2 * 1024 * 1024 - 4096, 4096),
                ),
                IoIntent::Announce,
            );
        }

        sched.flush(&mut session, Some(&scope));

        let mut phys = Vec::new();
        assert_eq!(sched.take_reads(1, &mut phys), 1);
        // Pioneer MUST win over earlier FIFO Prefetch!
        assert_eq!(phys[0].priority, Priority::Pioneer);
        assert_eq!(phys[0].read.len(), 14 * 1024 * 1024);

        // Complete with a giant 14 MiB backing buffer (`slice_len * 4 < parent_len` -> 3,584x ratio!).
        let giant_buf = ByteBuffer::full(0x5A, phys[0].read.len());
        let giant_addr_range =
            giant_buf.as_ptr().addr()..(giant_buf.as_ptr().addr() + giant_buf.len());
        sched.complete(
            phys[0].id,
            Ok(ReadResult::new(BufferHandle::new_host(giant_buf), None)),
        );

        let mut completions = Vec::new();
        assert_eq!(session.poll_completions(&mut completions), 1);
        assert_eq!(completions[0].request_id, fetch_pioneer);
        drop(completions); // Drop active Fetch slice so giant_buf has 0 active Fetch refs!

        // Now Fetch the previously `Announce`d 4 KiB slice -> MUST hit `EntryState::Held` in 0 I/O
        // AND its pointer MUST be detached outside `giant_addr_range` (`S9`!).
        let hit_req = session.submit(announced_target, IoIntent::Fetch(Priority::Demand));
        sched.flush(&mut session, Some(&scope));

        let mut hit_out = Vec::new();
        assert_eq!(session.poll_completions(&mut hit_out), 1);
        assert_eq!(hit_out[0].request_id, hit_req);
        let held_slice = hit_out[0]
            .result
            .as_ref()
            .unwrap_or_else(|_| unreachable!())
            .as_host();
        assert_eq!(held_slice.len(), 4096);
        assert!(held_slice.is_aligned(Alignment::new(64)));
        assert!(
            !giant_addr_range.contains(&held_slice.as_ptr().addr()),
            "EntryState::Held pinned coalesced 14 MiB backing instead of detaching!"
        );

        // Dropping `IoScope` cleans up remaining `Held` slices -> cached_bytes returns to 0!
        drop(scope);
        assert_eq!(budget.cached_bytes(), 0);
    }

    #[test]
    fn s2_read_batch_5000_columns_wakes_exactly_once() {
        // S2 / R12 Gate: 5,000-column wide `ReadBatch` wakes parked waker O(1) (exactly 1 wake total).
        const COLS: u64 = 5_000;

        let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj = sched.register(ObjectSpec::new(
            ObjectIdentity::named("s3://bucket/wide_5000.vortex"),
            5_000,
            None, // Keep all 5,000 reads distinct to stress 5,000 independent completions!
            Some(COLS * 4096),
        ));

        let scope = sched.scope();
        let mut session = sched.session(&scope);

        let mut builder = ReadBatchBuilder::with_capacity(COLS as usize);
        for c in 0..COLS {
            let _ = builder.add_fetch(ReadTarget::new(obj, ByteRead::range(c * 4096, 64)));
        }

        let batch = session.submit_batch(builder, Priority::Demand);
        sched.flush(&mut session, Some(&scope));

        let wakes = Arc::new(AtomicUsize::new(0));
        match batch.poll() {
            ReadBatchStep::Blocked(waiter) => {
                assert!(!waiter.register(CountWaker::build(&wakes)));
            }
            ReadBatchStep::Ready(_) => unreachable!("expected Blocked"),
        }

        let mut phys = Vec::with_capacity(COLS as usize);
        assert_eq!(sched.take_reads(COLS as usize, &mut phys), COLS as usize);

        for (i, p) in phys.into_iter().enumerate() {
            let payload = ByteBuffer::full((i & 0xFF) as u8, 64);
            sched.complete(
                p.id,
                Ok(ReadResult::new(BufferHandle::new_host(payload), None)),
            );
            if (i as u64) + 1 < COLS {
                assert_eq!(
                    wakes.load(Ordering::SeqCst),
                    0,
                    "premature wake on column {i}"
                );
            }
        }

        // Exactly 1 wake across all 5,000 column completions!
        assert_eq!(wakes.load(Ordering::SeqCst), 1);
        match batch.poll() {
            ReadBatchStep::Ready(Ok(buffers)) => {
                assert_eq!(buffers.len(), COLS as usize);
                assert_eq!(buffers[4_999].as_host().as_slice()[0], (4_999 & 0xFF) as u8);
            }
            other => unreachable!("expected Ready(Ok), got {other:?}"),
        }
    }

    #[test]
    fn object_store_overlapping_skipped_right_never_truncates_physical_read() {
        let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj = sched.register(ObjectSpec::new(
            ObjectIdentity::named("s3://bucket/overlap_skipped.parquet"),
            4,
            Some(CoalesceConfig::object_store()),
            Some(4 * 1024 * 1024),
        ));

        let scope = sched.scope();
        let mut session = sched.session(&scope);

        // Case 1: `seed = 0..100_000`, `cand1 = 300_000..380_000` (skipped: 380k > 2 * 180k),
        // `cand2 = 310_000..350_000` (fully contained inside `cand1`, so total useful stays 180k
        // and required end is 380k -> must NOT falsely admit with truncated 0..350k read!).
        let r_seed = session.submit(
            ReadTarget::new(obj, ByteRead::range(0, 100_000)),
            IoIntent::Fetch(Priority::Pioneer),
        );
        let r_c1 = session.submit(
            ReadTarget::new(obj, ByteRead::range(300_000, 80_000)),
            IoIntent::Fetch(Priority::Demand),
        );
        let r_c2 = session.submit(
            ReadTarget::new(obj, ByteRead::range(310_000, 40_000)),
            IoIntent::Fetch(Priority::Demand),
        );
        sched.flush(&mut session, Some(&scope));

        let mut phys = Vec::new();
        assert_eq!(sched.take_reads(4, &mut phys), 2);
        assert_eq!(phys[0].read, ByteRead::range(0, 100_000));
        // Second physical read merges overlapping `cand1` (300k..380k) and `cand2` (310k..350k) into 300k..380k!
        assert_eq!(phys[1].read, ByteRead::range(300_000, 80_000));

        for p in phys.drain(..) {
            let buf = ByteBuffer::full(0xAB, p.read.len());
            sched.complete(p.id, Ok(ReadResult::new(BufferHandle::new_host(buf), None)));
        }
        let mut done = Vec::new();
        assert_eq!(session.poll_completions(&mut done), 3);
        assert!(done.iter().all(|c| c.result.is_ok()));
        let _ = (r_seed, r_c1, r_c2);

        // Case 2: When a subsequent dense neighbor (`cand3 = 380_000..500_000`) DOES bring total
        // useful to 300k (`span = 500k <= 600k`), `cand1` (300k..380k) and `cand2` (310k..350k)
        // and `cand3` are all drained AND physical read spans full `0..500_000`!
        let _ = session.submit(
            ReadTarget::new(obj, ByteRead::range(0, 100_000)),
            IoIntent::Fetch(Priority::Pioneer),
        );
        let _ = session.submit(
            ReadTarget::new(obj, ByteRead::range(300_000, 80_000)),
            IoIntent::Fetch(Priority::Demand),
        );
        let _ = session.submit(
            ReadTarget::new(obj, ByteRead::range(310_000, 40_000)),
            IoIntent::Fetch(Priority::Demand),
        );
        let _ = session.submit(
            ReadTarget::new(obj, ByteRead::range(380_000, 120_000)),
            IoIntent::Fetch(Priority::Demand),
        );
        sched.flush(&mut session, Some(&scope));

        assert_eq!(sched.take_reads(4, &mut phys), 1);
        assert_eq!(phys[0].read, ByteRead::range(0, 500_000));
        let buf = ByteBuffer::full(0xCD, 500_000);
        sched.complete(
            phys[0].id,
            Ok(ReadResult::new(BufferHandle::new_host(buf), None)),
        );
        done.clear();
        assert_eq!(session.poll_completions(&mut done), 4);
        assert!(done.iter().all(|c| c.result.is_ok()));
    }

    #[test]
    fn shared_scope_retains_multi_morsel_segment_across_sibling_sessions_in_zero_extra_reads() {
        let budget = SegmentBudget::new(4 * 1024 * 1024);
        let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget.clone())));
        let obj = sched.register(ObjectSpec::nvme("shared-seg.vortex", Some(1 << 20)));
        let scope = sched.scope();
        let mut s1 = sched.session(&scope);
        let mut s2 = sched.session(&scope);
        let mut s3 = sched.session(&scope);

        let target = ReadTarget::new(obj, ByteRead::range(4096, 65_536));
        let mut b1 = super::super::read_batch::ReadBatchBuilder::with_capacity(1);
        b1.add_fetch_retained(target, true);
        let batch1 = b1.submit_into(&mut s1, Priority::Demand);
        sched.flush(&mut s1, Some(&scope));

        let mut phys = Vec::new();
        assert_eq!(sched.take_reads(4, &mut phys), 1);
        sched.complete(
            phys[0].id,
            Ok(ReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(0x7A, 65_536)),
                None,
            )),
        );
        assert!(batch1.is_ready());
        assert_eq!(budget.cached_bytes(), 65_536);

        // Sibling workers sharing `scope` hit `EntryState::Held` synchronously with 0 physical reads!
        let mut b2 = super::super::read_batch::ReadBatchBuilder::with_capacity(1);
        b2.add_fetch_retained(target, true);
        let batch2 = b2.submit_into(&mut s2, Priority::Demand);
        sched.flush(&mut s2, Some(&scope));
        assert!(batch2.is_ready());
        phys.clear();
        assert_eq!(sched.take_reads(4, &mut phys), 0);

        let mut b3 = super::super::read_batch::ReadBatchBuilder::with_capacity(1);
        b3.add_fetch_retained(target, true);
        let batch3 = b3.submit_into(&mut s3, Priority::Demand);
        sched.flush(&mut s3, Some(&scope));
        assert!(batch3.is_ready());
        assert_eq!(sched.take_reads(4, &mut phys), 0);

        // Dropping `scope` deterministically releases the shared cached segment.
        drop(scope);
        assert_eq!(budget.cached_bytes(), 0);
    }
}
