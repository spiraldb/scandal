//! Owned hardened sans-IO `IoScheduler` (`DESIGN.md` §4.1–4.2, `PR #12594`, `R4`, `R12`, `R19`, `S2`, `S9`).

mod admission;
mod ahead;
pub(crate) use ahead::{InterestSink, ReadAhead};
mod completion;
mod demand;
mod dispatch;
mod flush;
mod reclaim;
mod reservation;
mod shards;
#[cfg(test)]
mod tests;
mod withdrawal;

use std::collections::{BTreeSet, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU32, AtomicU64, AtomicUsize, Ordering};

use hashbrown::HashMap;
use parking_lot::{Mutex, RwLock};
use rustc_hash::FxBuildHasher;
use smallvec::SmallVec;
use vortex_array::buffer::BufferHandle;
use vortex_error::{SharedVortexResult, vortex_err};

use crate::budget::SegmentBudget;
use crate::io::object::{ObjectId, ObjectIdentity, ObjectSpec};
use crate::io::scope::{IoScope, ScopeId};
use crate::io::session::{IoSession, SessionId};
use crate::io::types::{ByteRead, IoLimits, MemoryPlacement, PhysicalReadId};
use crate::kernel::ObjectLatencyProfile;
use crate::sync::{WaitQueue, Waiter};

pub use self::admission::IoAdmission;
use self::demand::{BatchDeliveries, Demand, EntryState, SessionDeliveries};
use self::reservation::{ReadReservation, ReadSlots};
use self::shards::ShardIndex;

pub(super) const NUM_SUB_SHARDS: usize = 16;

#[inline]
pub(super) fn stripe_shift_for_coalesce(max_size: u64) -> u32 {
    max_size
        .max(1 << 22)
        .next_power_of_two()
        .trailing_zeros()
        .clamp(22, 24)
}

#[repr(align(128))]
struct SubShard {
    queued_in_formable: AtomicBool,
    demand: Mutex<Demand>,
}

impl SubShard {
    fn new() -> Self {
        Self {
            queued_in_formable: AtomicBool::new(false),
            demand: Mutex::new(Demand::new()),
        }
    }
}

#[repr(align(64))]
struct CachePadded<T>(T);

impl<T> std::ops::Deref for CachePadded<T> {
    type Target = T;
    #[inline]
    fn deref(&self) -> &T {
        &self.0
    }
}

struct ObjectShard {
    id: ObjectId,
    spec: ObjectSpec,
    stripe_shift: u32,
    latency_rtt_ns: CachePadded<AtomicU64>,
    latency_bw_bps: CachePadded<AtomicU64>,
    slots: Arc<ReadSlots>,
    seeded_mask: CachePadded<AtomicU16>,
    pioneer_mask: CachePadded<AtomicU16>,
    object_len: CachePadded<AtomicU64>,
    sub_shards: [SubShard; NUM_SUB_SHARDS],
}

impl ObjectShard {
    #[inline]
    fn sub_shard_for_read(&self, read: ByteRead) -> usize {
        match read {
            ByteRead::Range { offset, .. } => {
                ((offset >> self.stripe_shift) as usize) & (NUM_SUB_SHARDS - 1)
            }
            ByteRead::Suffix { .. } => 0,
        }
    }

    #[inline]
    fn object_len(&self) -> Option<u64> {
        let len = self.object_len.load(Ordering::Acquire);
        if len == u64::MAX { None } else { Some(len) }
    }

    #[inline]
    fn set_object_len(&self, len: u64) {
        self.object_len.store(len, Ordering::Release);
    }

    #[inline]
    fn update_seed_masks(&self, sub_idx: usize, has_seeds: bool, has_pioneer: bool) {
        let bit = 1u16 << sub_idx;
        if has_seeds {
            self.seeded_mask.fetch_or(bit, Ordering::Release);
        } else {
            self.seeded_mask.fetch_and(!bit, Ordering::Release);
        }
        if has_pioneer {
            self.pioneer_mask.fetch_or(bit, Ordering::Release);
        } else {
            self.pioneer_mask.fetch_and(!bit, Ordering::Release);
        }
    }
}

struct Registry {
    by_id: HashMap<ObjectId, Arc<ObjectShard>, FxBuildHasher>,
    by_identity: HashMap<ObjectIdentity, Arc<ReadSlots>, FxBuildHasher>,
    next_id: u32,
}

impl Registry {
    fn existing(
        &self,
        identity: &ObjectIdentity,
        profile: Option<ObjectLatencyProfile>,
    ) -> Option<ObjectId> {
        let id = self.by_identity.get(identity)?.current()?;
        if let Some(p) = profile {
            let shard = &self.by_id[&id];
            shard.latency_rtt_ns.store(p.rtt_ns, Ordering::Relaxed);
            shard
                .latency_bw_bps
                .store(p.bandwidth_bytes_per_sec, Ordering::Relaxed);
        }
        Some(id)
    }
}

#[repr(align(128))]
struct PaddedUsize(AtomicUsize);

/// One charge moves with each published fetch, including across retries.
/// Terminal delivery, withdrawal and rejection all release it by ownership.
struct LiveFetch(Arc<PaddedUsize>);

impl LiveFetch {
    fn acquire(count: &Arc<PaddedUsize>) -> Self {
        count.0.fetch_add(1, Ordering::Release);
        Self(Arc::clone(count))
    }
}

impl Drop for LiveFetch {
    fn drop(&mut self) {
        let previous = self.0.0.fetch_sub(1, Ordering::Release);
        debug_assert_ne!(previous, 0);
    }
}

#[repr(align(128))]
struct PaddedFormable(Mutex<VecDeque<(Arc<ObjectShard>, usize)>>);

#[repr(align(128))]
struct PaddedU64(AtomicU64);

/// Hardened sans-IO `IoScheduler` (`DESIGN.md` §4.1–4.2, `PR #12594`, `R4`, `R12`, `R19`, `S2`, `S9`).
///
/// Zero syscalls, zero `Instant::now()`, zero runtime task spawns:
/// - **Gap 1 Closed (Detach-on-Retain)**: Slices cut from coalesced buffers into `EntryState::Held`
///   copy into standalone allocations whenever `slice_len * 4 < parent_len` (`R4`, `S9`).
/// - **Gap 2 Closed (Pioneer Priority + `IoLimits`)**: `Demand::seeds` orders by
///   `(Priority::{Pioneer, Demand, Prefetch}, seq)` and enforces global `IoLimits` + `SegmentBudget` 75% prefetch gate (`R3`, `R19`).
/// - **Gap 3 Closed (`ReadBatch` $O(1)$ Wake)**: Batched `SessionInbox::deliver_batch` routes directly
///   into single-allocation `ReadBatch` slots (`R12`, `S2`).
pub struct IoScheduler {
    limits: IoLimits,
    budget: Option<SegmentBudget>,
    registry: RwLock<Registry>,
    shards: ShardIndex,
    cached_stripes: Mutex<BTreeSet<(ObjectId, usize)>>,
    retired_reads: Mutex<HashMap<PhysicalReadId, ReadReservation, FxBuildHasher>>,
    formable: [PaddedFormable; NUM_SUB_SHARDS],
    pioneer_formable: PaddedFormable,
    pioneer_formable_len: PaddedUsize,
    formable_cursor: PaddedUsize,
    formable_len: PaddedUsize,
    forming_reads: PaddedUsize,
    in_flight_reads: PaddedUsize,
    pending_fetches: Arc<PaddedUsize>,
    in_flight_bytes: PaddedUsize,
    gap_slab_bytes: PaddedUsize,
    held_host_bytes: PaddedUsize,
    next_seed_seq: PaddedU64,
    next_session_id: AtomicU32,
    next_scope_id: AtomicU32,
    active_sessions: Arc<AtomicUsize>,
    driver_queue: WaitQueue,
    orphan_epoch: PaddedU64,
    metadata_cache: Arc<crate::io::MetadataCache>,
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
            shards: ShardIndex::default(),
            cached_stripes: Mutex::default(),
            retired_reads: Mutex::new(HashMap::with_hasher(FxBuildHasher)),
            formable: std::array::from_fn(|_| PaddedFormable(Mutex::new(VecDeque::new()))),
            pioneer_formable: PaddedFormable(Mutex::new(VecDeque::new())),
            pioneer_formable_len: PaddedUsize(AtomicUsize::new(0)),
            formable_cursor: PaddedUsize(AtomicUsize::new(0)),
            formable_len: PaddedUsize(AtomicUsize::new(0)),
            forming_reads: PaddedUsize(AtomicUsize::new(0)),
            in_flight_reads: PaddedUsize(AtomicUsize::new(0)),
            pending_fetches: Arc::new(PaddedUsize(AtomicUsize::new(0))),
            in_flight_bytes: PaddedUsize(AtomicUsize::new(0)),
            gap_slab_bytes: PaddedUsize(AtomicUsize::new(0)),
            held_host_bytes: PaddedUsize(AtomicUsize::new(0)),
            next_seed_seq: PaddedU64(AtomicU64::new(1)),
            next_session_id: AtomicU32::new(1),
            next_scope_id: AtomicU32::new(1),
            active_sessions: Arc::new(AtomicUsize::new(0)),
            driver_queue: WaitQueue::new(),
            orphan_epoch: PaddedU64(AtomicU64::new(0)),
            metadata_cache: Arc::new(crate::io::MetadataCache::new()),
        }
    }

    /// Replaces the scheduler's scan-global [`crate::io::MetadataCache`].
    #[must_use]
    pub fn with_metadata_cache(mut self, cache: Arc<crate::io::MetadataCache>) -> Self {
        self.metadata_cache = cache;
        self
    }

    /// Returns the format-agnostic scan-global [`crate::io::MetadataCache`].
    #[inline]
    #[must_use]
    pub const fn metadata_cache(&self) -> &Arc<crate::io::MetadataCache> {
        &self.metadata_cache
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
        let default = ObjectLatencyProfile::infer_from_coalesce(spec.coalesce);
        self.register_with_default_latency(spec, default)
    }

    /// Seeds a new object's latency from its backend independently of coalescing.
    /// Repeated registrations retain live transfer observations. An explicit
    /// [`ObjectSpec::with_latency_profile`] still overrides either value.
    pub fn register_with_default_latency(
        &self,
        mut spec: ObjectSpec,
        default: ObjectLatencyProfile,
    ) -> ObjectId {
        let explicit_profile = spec.latency_override.take();
        let profile = explicit_profile.unwrap_or(default);
        if let Some(id) = self
            .registry
            .read()
            .existing(&spec.identity, explicit_profile)
        {
            return id;
        }
        let mut reg = self.registry.write();
        if let Some(id) = reg.existing(&spec.identity, explicit_profile) {
            return id;
        }
        assert_ne!(reg.next_id, 0, "scheduler object IDs exhausted");
        let id = ObjectId(reg.next_id);
        reg.next_id = reg.next_id.wrapping_add(1);
        let slots = reg
            .by_identity
            .entry(spec.identity.clone())
            .or_insert_with(|| Arc::new(ReadSlots::new(spec.identity.clone())));
        slots.activate(id);
        let shard = Arc::new(ObjectShard {
            id,
            sub_shards: std::array::from_fn(|_| SubShard::new()),
            latency_rtt_ns: CachePadded(AtomicU64::new(profile.rtt_ns)),
            latency_bw_bps: CachePadded(AtomicU64::new(profile.bandwidth_bytes_per_sec)),
            slots: Arc::clone(slots),
            seeded_mask: CachePadded(AtomicU16::new(0)),
            pioneer_mask: CachePadded(AtomicU16::new(0)),
            object_len: CachePadded(AtomicU64::new(spec.len.unwrap_or(u64::MAX))),
            stripe_shift: stripe_shift_for_coalesce(spec.coalesce.map_or(1 << 20, |c| c.max_size)),
            spec,
        });
        reg.by_id.insert(id, Arc::clone(&shard));
        self.shards.publish(id, Some(shard));
        id
    }

    #[inline]
    fn shard(&self, id: ObjectId) -> Option<Arc<ObjectShard>> {
        self.shards.get(id)?.load_full()
    }

    /// Looks up the `ObjectSpec` for a registered `ObjectId`.
    #[must_use]
    pub fn registration(&self, id: ObjectId) -> Option<ObjectSpec> {
        let shard = self.shard(id)?;
        let mut spec = shard.spec.clone();
        let rtt = shard.latency_rtt_ns.load(Ordering::Relaxed);
        let bw = shard.latency_bw_bps.load(Ordering::Relaxed);
        let current = ObjectLatencyProfile::new(rtt, bw);
        if current != ObjectLatencyProfile::infer_from_coalesce(spec.coalesce) {
            spec = spec.with_latency_profile(current);
        }
        Some(spec)
    }

    /// Looks up the live sans-IO [`ObjectLatencyProfile`] (`rtt_ns`, `bandwidth_bytes_per_sec`)
    /// for `id` in $O(1)$ without cloning `ObjectSpec`.
    #[must_use]
    pub fn latency_profile(&self, id: ObjectId) -> Option<ObjectLatencyProfile> {
        let shard = self.shard(id)?;
        Some(ObjectLatencyProfile::new(
            shard.latency_rtt_ns.load(Ordering::Relaxed),
            shard.latency_bw_bps.load(Ordering::Relaxed),
        ))
    }

    /// Looks up the live sans-IO [`ObjectLatencyProfile`] by [`ObjectIdentity`].
    #[must_use]
    pub fn latency_profile_by_identity(
        &self,
        identity: &ObjectIdentity,
    ) -> Option<ObjectLatencyProfile> {
        let reg = self.registry.read();
        let id = reg.by_identity.get(identity)?.current()?;
        let shard = reg.by_id.get(&id)?;
        Some(ObjectLatencyProfile::new(
            shard.latency_rtt_ns.load(Ordering::Relaxed),
            shard.latency_bw_bps.load(Ordering::Relaxed),
        ))
    }

    /// Returns a conservative storage round-trip latency hint (`ns`) across registered objects
    /// (maximum `rtt_ns` observed or configured on any registered object, or `0` if none).
    #[must_use]
    pub fn object_rtt_ns_hint(&self) -> u64 {
        let reg = self.registry.read();
        reg.by_id
            .values()
            .map(|shard| shard.latency_rtt_ns.load(Ordering::Relaxed))
            .max()
            .unwrap_or(0)
    }

    /// Recommends an initial footer / tail prefetch size in bytes for `object_id`, derived from
    /// its live [`ObjectLatencyProfile`] (`rtt_ns`, `bandwidth_bytes_per_sec`) and [`CoalesceConfig`],
    /// clamped to `file_len` (or the object's known length) when available.
    #[must_use]
    pub fn recommended_footer_tail_bytes(&self, object_id: ObjectId, file_len: Option<u64>) -> u32 {
        const MIN_TAIL_BYTES: u64 = 64 * 1024;
        const DEFAULT_MAX_TAIL_BYTES: u64 = 2 * 1024 * 1024;
        const HARD_MAX_TAIL_BYTES: u64 = 4 * 1024 * 1024;

        let (rtt_ns, bw_bps, coalesce, known_len) = {
            let reg = self.registry.read();
            match reg.by_id.get(&object_id) {
                Some(shard) => {
                    let len = file_len.or_else(|| shard.object_len()).or(shard.spec.len);
                    (
                        shard.latency_rtt_ns.load(Ordering::Relaxed),
                        shard.latency_bw_bps.load(Ordering::Relaxed),
                        shard.spec.coalesce,
                        len,
                    )
                }
                None => (0, 0, None, file_len),
            }
        };

        let bdp_bytes = u64::try_from((u128::from(rtt_ns) * u128::from(bw_bps)) / 1_000_000_000)
            .unwrap_or(HARD_MAX_TAIL_BYTES);
        let max_tail = coalesce.map_or(DEFAULT_MAX_TAIL_BYTES, |c| {
            c.distance.clamp(MIN_TAIL_BYTES, HARD_MAX_TAIL_BYTES)
        });
        let mut target = bdp_bytes.clamp(MIN_TAIL_BYTES, max_tail);
        if let Some(len) = known_len {
            target = target.min(len);
        }
        u32::try_from(target).unwrap_or(u32::MAX)
    }

    /// Updates the sans-IO [`ObjectLatencyProfile`] for `id` using explicit `now_ns: u64`
    /// host timestamps (`dispatch_ns` -> `first_byte_ns` -> `complete_ns` over `bytes_transferred`),
    /// smoothing into the shard's EWMA `(3/4 prev + 1/4 sample)` with zero syscalls inside core.
    pub fn observe_transfer_sample_ns(
        &self,
        id: ObjectId,
        dispatch_ns: u64,
        first_byte_ns: u64,
        complete_ns: u64,
        bytes_transferred: u64,
    ) {
        let Some(shard) = self.shard(id) else {
            return;
        };
        let prev = ObjectLatencyProfile::new(
            shard.latency_rtt_ns.load(Ordering::Relaxed),
            shard.latency_bw_bps.load(Ordering::Relaxed),
        );
        let sample = ObjectLatencyProfile::from_timestamps_ns(
            dispatch_ns,
            first_byte_ns,
            complete_ns,
            bytes_transferred,
            prev,
        );
        let next_rtt = if prev.rtt_ns == 0 {
            sample.rtt_ns
        } else {
            (prev.rtt_ns.saturating_mul(3).saturating_add(sample.rtt_ns)) / 4
        };
        shard.latency_rtt_ns.store(next_rtt, Ordering::Relaxed);
        if complete_ns > first_byte_ns && bytes_transferred > 0 {
            let next_bw =
                if prev.bandwidth_bytes_per_sec == 0 || prev.bandwidth_bytes_per_sec == u64::MAX {
                    sample.bandwidth_bytes_per_sec
                } else {
                    (prev
                        .bandwidth_bytes_per_sec
                        .saturating_mul(3)
                        .saturating_add(sample.bandwidth_bytes_per_sec))
                        / 4
                };
            shard.latency_bw_bps.store(next_bw, Ordering::Relaxed);
        }
    }

    /// Unregisters an `ObjectId` from the scheduler, releasing any retained `Held` buffers,
    /// gap slabs and parked fetch waiters. The host must still call [`Self::complete`]
    /// for each issued read, including a read whose cancellation it acknowledges.
    pub fn unregister(&self, id: ObjectId) -> bool {
        self.unregister_guarded(id, ())
    }

    /// Retires the last host lease under the same guard used for registration and counting.
    /// Releases the guard after deactivating the ID, before draining buffers or waking
    /// waiters. A concurrent registration of that identity then gets a fresh object ID.
    pub fn unregister_guarded<G>(&self, id: ObjectId, lease_guard: G) -> bool {
        let removed = {
            let mut reg = self.registry.write();
            if let Some(shard) = reg.by_id.remove(&id) {
                if shard.slots.retire() {
                    reg.by_identity.remove(&shard.spec.identity);
                }
                Some(shard)
            } else {
                None
            }
        };
        drop(lease_guard);
        let Some(shard) = removed else {
            return false;
        };

        let mut rejected_inboxes: SessionDeliveries = SmallVec::new();
        let mut rejected_batches: BatchDeliveries = SmallVec::new();
        let unreg_err: SharedVortexResult<BufferHandle> =
            Err(Arc::new(vortex_err!("ObjectId {:?} unregistered", id)));

        // Keep the old slot reachable by completions until every demand lock
        // has transferred its charges. Object IDs are never reused. A caller
        // that pinned the slot sees either the live group or a retired demand.
        let mut orphaned = false;
        let mut removed_seeds = false;
        let mut drained_slab_bytes = 0usize;
        let mut drained_held_bytes = 0usize;
        for (sub_idx, sub) in shard.sub_shards.iter().enumerate() {
            let mut demand = sub.demand.lock();
            demand.retired = true;
            self.cache_transition(&shard, sub_idx, demand.has_host_cache(), false);
            demand.held_host_count = 0;
            removed_seeds |= demand.has_seeds();
            let slabs = std::mem::take(&mut demand.gap_slabs);
            let entries = std::mem::take(&mut demand.entries);
            demand.wanted_ranges.clear();
            for ring in &mut demand.seeds {
                ring.clear();
            }

            if !demand.in_flight.is_empty() {
                orphaned = true;
                let mut retired = self.retired_reads.lock();
                for (seq, group) in demand.in_flight.drain() {
                    retired.insert(PhysicalReadId::pack(id, seq), group.reservation);
                }
            }
            shard.update_seed_masks(sub_idx, false, false);
            demand.in_flight_count = 0;
            drop(demand);
            self.remove_formable_if_present(&shard, sub_idx);
            // Cached permits can wake a host that reenters complete(). Settle
            // them only after the ID handoff and outside every demand lock.
            let slabs: usize = slabs.into_iter().map(|s| s.buffer.len()).sum();
            let mut held = 0usize;
            for (k, entry) in entries {
                if !entry.fetches.is_empty() {
                    self.queue_rejected_fetches(
                        entry.fetches,
                        &unreg_err,
                        &mut rejected_inboxes,
                        &mut rejected_batches,
                    );
                }
                if let EntryState::Held { buffer, .. } = entry.state
                    && k.1 == MemoryPlacement::Host
                {
                    held = held.saturating_add(buffer.len());
                }
            }
            drained_slab_bytes = drained_slab_bytes.saturating_add(slabs);
            drained_held_bytes = drained_held_bytes.saturating_add(held);
        }
        self.shards.publish(id, None);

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
        if orphaned {
            self.notify_orphaned();
        } else if removed_seeds
            || ((drained_slab_bytes > 0 || drained_held_bytes > 0)
                && self.may_have_waiting_demand(0))
        {
            self.notify_driver();
        }
        for (_, batch, slots) in rejected_batches {
            batch.complete_slots(&slots);
        }
        for (_, inbox, mut completions) in rejected_inboxes {
            inbox.deliver_batch(&mut completions);
        }
        true
    }

    /// Creates a new RAII [`IoScope`] bound to this scheduler.
    #[must_use]
    pub fn scope(self: &Arc<Self>) -> IoScope {
        let id = ScopeId(self.next_scope_id.fetch_add(1, Ordering::Relaxed));
        IoScope::new(id, Arc::clone(self))
    }

    /// Creates a new worker [`IoSession`] associated with `scope`.
    #[must_use]
    pub(super) fn session(&self, scope: &IoScope) -> IoSession {
        let id = SessionId(self.next_session_id.fetch_add(1, Ordering::Relaxed));
        IoSession::new(
            Arc::downgrade(scope.scheduler()),
            id,
            scope.id(),
            Arc::clone(&self.active_sessions),
        )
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

    fn prefetch_window(&self) -> usize {
        const FALLBACK_PREFETCH_CAP: usize = 16 * 1024 * 1024;
        let window = if self.limits.in_flight_bytes > 0 {
            self.limits
                .in_flight_bytes
                .saturating_sub(self.in_flight_bytes())
        } else {
            FALLBACK_PREFETCH_CAP
        };
        if self.budget.is_some() {
            window
        } else {
            window.min(FALLBACK_PREFETCH_CAP)
        }
    }

    /// Estimate for pipelining demand, which can reclaim retained pages.
    #[inline]
    #[must_use]
    pub fn prefetch_headroom_bytes(&self) -> usize {
        let bdp_headroom = self.prefetch_window();
        match &self.budget {
            Some(budget) => {
                // Evictable `gap_slabs` and Host `EntryState::Held` slices are reclaimed on demand,
                // so exclude them before comparing against the 75% prefetch ceiling (never letting
                // `in_use` above the ceiling look like positive headroom).
                let reclaimable = self.retained_host_bytes();
                let ceiling = budget
                    .capacity_bytes()
                    .saturating_sub(budget.capacity_bytes() / 4);
                let non_reclaimable = budget.total_bytes().saturating_sub(reclaimable);
                let effective = ceiling.saturating_sub(non_reclaimable);
                bdp_headroom.min(effective)
            }
            None => bdp_headroom,
        }
    }

    /// Credit for optional host reads. These cannot evict retained pages.
    /// The dispatch path still owns the actual reservations.
    pub(crate) fn speculative_headroom(&self, object: ObjectId, slots: usize) -> Option<usize> {
        let shard = self.shard(object)?;
        if self
            .limits
            .concurrency
            .saturating_sub(self.in_flight_reads())
            < slots
            || shard.slots.remaining(&shard) < slots
        {
            return None;
        }
        let window = self.prefetch_window();
        Some(self.budget.as_ref().map_or(window, |budget| {
            window.min(budget.prefetch_headroom_bytes())
        }))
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

    /// Pricing hint for work that can advance a consumer. Count published
    /// fetches across queueing, coalescing and retries. Stale seed tickets,
    /// cache hints and unacknowledged orphan transfers have no waiting consumer.
    pub(crate) fn has_live_io(&self) -> bool {
        self.pending_fetches.0.load(Ordering::Acquire) != 0
    }

    /// Whether a seed is queued or another drain could still requeue it.
    /// A driver parking after a drain needs budget wakeups only in these cases.
    #[must_use]
    pub fn has_waiting_demand(&self) -> bool {
        self.may_have_waiting_demand(0)
    }

    // A global drain temporarily removes a seed from formable before it
    // reserves memory and read slots. Notify a concurrent drain too, so
    // releasing the last grant cannot race a failed reservation and requeue.
    fn may_have_waiting_demand(&self, own_operations: usize) -> bool {
        // Read the guard first. Acquiring a drain's final decrement makes
        // its republished seed visible to the subsequent queue check.
        self.forming_reads.0.load(Ordering::Acquire) > own_operations || self.has_formable_io()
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
        self.shard(object_id)?.object_len()
    }

    /// Returns the identity `object_id` was registered with, for keying caches across queries.
    #[must_use]
    pub fn object_identity(&self, object_id: ObjectId) -> Option<ObjectIdentity> {
        Some(self.shard(object_id)?.spec.identity.clone())
    }

    /// Returns the spec `object_id` was registered with (its length as registered), which
    /// [`Self::register`] resolves back to `object_id`.
    #[must_use]
    pub fn object_spec(&self, object_id: ObjectId) -> Option<ObjectSpec> {
        Some(self.shard(object_id)?.spec.clone())
    }

    fn enqueue_formable(&self, shard: &Arc<ObjectShard>, sub_idx: usize) {
        let sub = &shard.sub_shards[sub_idx];
        if !sub.queued_in_formable.load(Ordering::Acquire) {
            let is_pioneer = (shard.pioneer_mask.load(Ordering::Acquire) & (1u16 << sub_idx)) != 0;
            if is_pioneer {
                let mut q = self.pioneer_formable.0.lock();
                if !sub.queued_in_formable.swap(true, Ordering::AcqRel) {
                    q.push_back((Arc::clone(shard), sub_idx));
                    self.pioneer_formable_len.0.fetch_add(1, Ordering::Release);
                    self.formable_len.0.fetch_add(1, Ordering::Release);
                }
            } else {
                let mut q = self.formable[sub_idx].0.lock();
                if !sub.queued_in_formable.swap(true, Ordering::AcqRel) {
                    q.push_back((Arc::clone(shard), sub_idx));
                    self.formable_len.0.fetch_add(1, Ordering::Release);
                }
            }
        }
    }

    fn pop_formable(&self) -> Option<(Arc<ObjectShard>, usize)> {
        if self.pioneer_formable_len.0.load(Ordering::Acquire) > 0 {
            let mut q = self.pioneer_formable.0.lock();
            if let Some((shard, sub_idx)) = q.pop_front() {
                self.pioneer_formable_len.0.fetch_sub(1, Ordering::AcqRel);
                self.formable_len.0.fetch_sub(1, Ordering::AcqRel);
                shard.sub_shards[sub_idx]
                    .queued_in_formable
                    .store(false, Ordering::Release);
                return Some((shard, sub_idx));
            }
        }
        let start = self.formable_cursor.0.fetch_add(1, Ordering::Relaxed);
        for offset in 0..NUM_SUB_SHARDS {
            let idx = (start.wrapping_add(offset)) & (NUM_SUB_SHARDS - 1);
            if let Some(mut q) = self.formable[idx].0.try_lock()
                && let Some((shard, sub_idx)) = q.pop_front()
            {
                self.formable_len.0.fetch_sub(1, Ordering::AcqRel);
                shard.sub_shards[sub_idx]
                    .queued_in_formable
                    .store(false, Ordering::Release);
                return Some((shard, sub_idx));
            }
        }
        for offset in 0..NUM_SUB_SHARDS {
            let idx = (start.wrapping_add(offset)) & (NUM_SUB_SHARDS - 1);
            let mut q = self.formable[idx].0.lock();
            if let Some((shard, sub_idx)) = q.pop_front() {
                self.formable_len.0.fetch_sub(1, Ordering::AcqRel);
                shard.sub_shards[sub_idx]
                    .queued_in_formable
                    .store(false, Ordering::Release);
                return Some((shard, sub_idx));
            }
        }
        None
    }

    fn snapshot_formable(&self) -> smallvec::SmallVec<[(Arc<ObjectShard>, usize); 8]> {
        let mut out = smallvec::SmallVec::new();
        {
            let q = self.pioneer_formable.0.lock();
            out.extend(q.iter().cloned());
        }
        for f in &self.formable {
            let q = f.0.lock();
            out.extend(q.iter().cloned());
        }
        out
    }

    fn remove_formable_if_present(&self, shard: &Arc<ObjectShard>, sub_idx: usize) {
        let sub = &shard.sub_shards[sub_idx];
        if sub.queued_in_formable.load(Ordering::Acquire) {
            let mut q = self.formable[sub_idx].0.lock();
            if sub.queued_in_formable.swap(false, Ordering::AcqRel) {
                if let Some(pos) = q
                    .iter()
                    .position(|(s, si)| Arc::ptr_eq(s, shard) && *si == sub_idx)
                {
                    q.remove(pos);
                    self.formable_len.0.fetch_sub(1, Ordering::AcqRel);
                } else {
                    drop(q);
                    let mut pq = self.pioneer_formable.0.lock();
                    if let Some(pos) = pq
                        .iter()
                        .position(|(s, si)| Arc::ptr_eq(s, shard) && *si == sub_idx)
                    {
                        pq.remove(pos);
                        self.pioneer_formable_len.0.fetch_sub(1, Ordering::AcqRel);
                        self.formable_len.0.fetch_sub(1, Ordering::AcqRel);
                    }
                }
            }
        }
    }
}
