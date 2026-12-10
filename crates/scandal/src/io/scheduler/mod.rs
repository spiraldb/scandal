//! Owned hardened sans-IO `IoScheduler` (`DESIGN.md` §4.1–4.2, `PR #12594`, `R4`, `R12`, `R19`, `S2`, `S9`).

mod completion;
mod demand;
mod dispatch;
mod flush;
#[cfg(test)]
mod tests;

use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};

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
use crate::io::types::{IoLimits, MemoryPlacement};
use crate::kernel::ObjectLatencyProfile;
use crate::sync::{WaitQueue, Waiter};

use self::demand::{BatchDeliveries, Demand, EntryState, SessionDeliveries};

struct ObjectShard {
    id: ObjectId,
    spec: ObjectSpec,
    latency_rtt_ns: AtomicU64,
    latency_bw_bps: AtomicU64,
    queued_in_formable: AtomicBool,
    demand: Mutex<Demand>,
}

struct Registry {
    by_id: HashMap<ObjectId, Arc<ObjectShard>, FxBuildHasher>,
    by_identity: HashMap<ObjectIdentity, ObjectId, FxBuildHasher>,
    next_id: u32,
}

#[repr(align(128))]
struct PaddedUsize(AtomicUsize);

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
            metadata_cache: Arc::new(crate::io::MetadataCache::new()),
        }
    }

    /// Replaces the scheduler's scan-global [`crate::io::MetadataCache`].
    #[must_use]
    pub fn with_metadata_cache(mut self, cache: Arc<crate::io::MetadataCache>) -> Self {
        self.metadata_cache = cache;
        self
    }

    pub(crate) fn set_metadata_cache(&mut self, cache: Arc<crate::io::MetadataCache>) {
        self.metadata_cache = cache;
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
    pub fn register(&self, mut spec: ObjectSpec) -> ObjectId {
        let explicit_profile = spec.identity.decode_latency_hint();
        let profile = spec.latency_profile();
        spec.identity = spec.identity.without_latency_hint();
        if let Some(&existing) = self.registry.read().by_identity.get(&spec.identity) {
            if let Some(p) = explicit_profile
                && let Some(shard) = self.registry.read().by_id.get(&existing)
            {
                shard.latency_rtt_ns.store(p.rtt_ns, Ordering::Relaxed);
                shard
                    .latency_bw_bps
                    .store(p.bandwidth_bytes_per_sec, Ordering::Relaxed);
            }
            return existing;
        }
        let mut reg = self.registry.write();
        if let Some(&existing) = reg.by_identity.get(&spec.identity) {
            if let Some(p) = explicit_profile
                && let Some(shard) = reg.by_id.get(&existing)
            {
                shard.latency_rtt_ns.store(p.rtt_ns, Ordering::Relaxed);
                shard
                    .latency_bw_bps
                    .store(p.bandwidth_bytes_per_sec, Ordering::Relaxed);
            }
            return existing;
        }
        let id = ObjectId(reg.next_id);
        reg.next_id = reg.next_id.wrapping_add(1);
        let shard = Arc::new(ObjectShard {
            id,
            demand: Mutex::new(Demand::new(spec.len)),
            spec: spec.clone(),
            latency_rtt_ns: AtomicU64::new(profile.rtt_ns),
            latency_bw_bps: AtomicU64::new(profile.bandwidth_bytes_per_sec),
            queued_in_formable: AtomicBool::new(false),
        });
        reg.by_identity.insert(spec.identity, id);
        reg.by_id.insert(id, shard);
        id
    }

    /// Looks up the `ObjectSpec` for a registered `ObjectId`.
    #[must_use]
    pub fn registration(&self, id: ObjectId) -> Option<ObjectSpec> {
        let reg = self.registry.read();
        let shard = reg.by_id.get(&id)?;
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
        let reg = self.registry.read();
        let shard = reg.by_id.get(&id)?;
        Some(ObjectLatencyProfile::new(
            shard.latency_rtt_ns.load(Ordering::Relaxed),
            shard.latency_bw_bps.load(Ordering::Relaxed),
        ))
    }

    /// Looks up the live sans-IO [`ObjectLatencyProfile`] by [`ObjectIdentity`] (ignoring any
    /// attached latency hint suffix on `identity`).
    #[must_use]
    pub fn latency_profile_by_identity(
        &self,
        identity: &ObjectIdentity,
    ) -> Option<ObjectLatencyProfile> {
        let clean = identity.without_latency_hint();
        let reg = self.registry.read();
        let &id = reg.by_identity.get(&clean)?;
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
    pub fn recommended_footer_tail_bytes(
        &self,
        object_id: ObjectId,
        file_len: Option<u64>,
    ) -> u32 {
        const MIN_TAIL_BYTES: u64 = 64 * 1024;
        const DEFAULT_MAX_TAIL_BYTES: u64 = 2 * 1024 * 1024;
        const HARD_MAX_TAIL_BYTES: u64 = 4 * 1024 * 1024;

        let (rtt_ns, bw_bps, coalesce, known_len) = {
            let reg = self.registry.read();
            match reg.by_id.get(&object_id) {
                Some(shard) => {
                    let len = file_len
                        .or_else(|| shard.demand.lock().object_len)
                        .or(shard.spec.len);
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
        let reg = self.registry.read();
        let Some(shard) = reg.by_id.get(&id) else {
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
    /// gap slabs, in-flight reservations, and parked fetch waiters cleanly.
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
        let Some(shard) = removed else {
            return false;
        };

        let mut rejected_inboxes: SessionDeliveries = SmallVec::new();
        let mut rejected_batches: BatchDeliveries = SmallVec::new();
        let unreg_err: SharedVortexResult<BufferHandle> =
            Err(Arc::new(vortex_err!("ObjectId {:?} unregistered", id)));

        let (drained_slab_bytes, drained_held_bytes, drained_if_reads, drained_if_bytes) = {
            let mut demand = shard.demand.lock();
            let slabs: usize = demand.gap_slabs.drain(..).map(|s| s.buffer.len()).sum();
            let mut held = 0usize;
            for (k, mut entry) in demand.entries.drain() {
                if !entry.fetches.is_empty() {
                    Self::queue_rejected_fetches(
                        &mut entry,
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
            demand.wanted_ranges.clear();
            for ring in &mut demand.seeds {
                ring.clear();
            }

            let mut if_reads = 0usize;
            let mut if_bytes = 0usize;
            for (_, group) in demand.in_flight.drain() {
                if_reads += 1;
                if_bytes = if_bytes.saturating_add(group.byte_len);
                if group.budget_reserved
                    && let Some(budget) = &self.budget
                {
                    budget.release_for(group.byte_len, group.placement);
                }
            }
            demand.in_flight_count = 0;
            (slabs, held, if_reads, if_bytes)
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
        if drained_if_reads > 0 {
            self.in_flight_reads
                .0
                .fetch_sub(drained_if_reads, Ordering::AcqRel);
        }
        if drained_if_bytes > 0 {
            self.in_flight_bytes
                .0
                .fetch_sub(drained_if_bytes, Ordering::AcqRel);
        }
        for (_, batch, mut slots) in rejected_batches {
            batch.complete_slots(&mut slots);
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
                let ceiling = budget
                    .capacity_bytes()
                    .saturating_sub(budget.capacity_bytes() / 4);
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
