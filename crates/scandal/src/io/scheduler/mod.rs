//! Owned hardened sans-IO `IoScheduler` (`DESIGN.md` §4.1–4.2, `PR #12594`, `R4`, `R12`, `R19`, `S2`, `S9`).

mod admission;
mod ahead;
pub(crate) use ahead::{InterestSink, ReadAheadLease};
mod completion;
mod demand;
mod dispatch;
mod drivers;
pub use drivers::DispatchRegistration;
mod flush;
mod ready;
mod reclaim;
mod reservation;
mod seeds;
mod settlement;
mod shards;
pub(super) use settlement::PendingNotifications;
#[cfg(test)]
mod tests;
mod withdrawal;

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, AtomicU64, AtomicUsize, Ordering};

use hashbrown::HashMap;
use parking_lot::{Mutex, RwLock};
use rustc_hash::FxBuildHasher;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::budget::SegmentBudget;
use crate::io::object::{ObjectId, ObjectIdentity, ObjectSpec};
use crate::io::scope::{IoScope, ScopeId};
use crate::io::session::{IoSession, SessionId};
use crate::io::types::{ByteRead, IoLimits, PhysicalRead, PhysicalReadId, PhysicalReadResult};
use crate::kernel::ObjectLatencyProfile;
use crate::sync::Waiter;

pub use self::admission::IoResourceSnapshot;
use self::demand::{DemandEntryState, StripeDemand};
pub use self::reservation::ExtraReadBytesPermit;
use self::reservation::{PhysicalReadReservation, ReadSlots};
use self::shards::ShardIndex;

pub(super) const NUM_SUB_SHARDS: usize = 16;

#[inline]
pub(super) fn stripe_shift_for_coalesce(max_span_bytes: u64) -> u32 {
    max_span_bytes
        .max(1 << 22)
        .next_power_of_two()
        .trailing_zeros()
        .clamp(22, 24)
}

#[repr(align(128))]
struct SubShard {
    stripe_demand: Mutex<StripeDemand>,
}

impl SubShard {
    fn new() -> Self {
        Self {
            stripe_demand: Mutex::new(StripeDemand::new()),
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
    object_len_bytes: CachePadded<AtomicU64>,
    sub_shards: [SubShard; NUM_SUB_SHARDS],
}

impl ObjectShard {
    #[inline]
    fn sub_shard_for_read(&self, read: ByteRead) -> usize {
        match read {
            ByteRead::Range {
                byte_offset: offset,
                ..
            } => ((offset >> self.stripe_shift) as usize) & (NUM_SUB_SHARDS - 1),
            ByteRead::Suffix { .. } => 0,
        }
    }

    #[inline]
    fn object_len(&self) -> Option<u64> {
        let len = self.object_len_bytes.load(Ordering::Acquire);
        if len == u64::MAX { None } else { Some(len) }
    }

    #[inline]
    fn accept_length(&self, len: u64) -> bool {
        // Suffixes published after discovery are keyed by their absolute
        // range. A different length requires a new object registration.
        len != u64::MAX
            && match self.object_len_bytes.compare_exchange(
                u64::MAX,
                len,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => true,
                Err(known) => known == len,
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

struct ReadFormationGuard<'a>(&'a IoScheduler);

impl Drop for ReadFormationGuard<'_> {
    fn drop(&mut self) {
        let io = self.0;
        let previous = io.forming_reads.0.fetch_sub(1, Ordering::AcqRel);
        debug_assert_ne!(previous, 0);
        // A competing driver may be parked for a provisional hint without
        // any subscriber to signal its departure. Retire only after all
        // restoration, publication and withdrawal callbacks are complete.
        if previous == 1 && !io.needs_driver() {
            io.drivers.idle();
        }
    }
}

impl IoScheduler {
    // Cover transitions where neither queue ownership nor in-flight
    // reservations alone account for the work being driven.
    fn read_formation_guard(&self) -> ReadFormationGuard<'_> {
        self.forming_reads.0.fetch_add(1, Ordering::AcqRel);
        ReadFormationGuard(self)
    }
}

/// One charge moves with each published fetch, including across retries.
/// Terminal delivery, withdrawal and rejection all release it by ownership.
struct PendingFetchGuard(Arc<PaddedUsize>);

impl PendingFetchGuard {
    fn acquire(count: &Arc<PaddedUsize>) -> Self {
        count.0.fetch_add(1, Ordering::Release);
        Self(Arc::clone(count))
    }
}

impl Drop for PendingFetchGuard {
    fn drop(&mut self) {
        let previous = self.0.0.fetch_sub(1, Ordering::Release);
        debug_assert_ne!(previous, 0);
    }
}

#[repr(align(128))]
struct PaddedU64(AtomicU64);

/// Hardened sans-IO `IoScheduler` (`DESIGN.md` §4.1–4.2, `PR #12594`, `R4`, `R12`, `R19`, `S2`, `S9`).
///
/// Zero syscalls, zero `Instant::now()`, zero runtime task spawns:
/// - **Gap 1 Closed (Detach-on-Retain)**: Slices cut from coalesced buffers into `DemandEntryState::Held`
///   copy into standalone allocations whenever `slice_len * 4 < parent_len` (`R4`, `S9`).
/// - **Gap 2 Closed (pioneer priority + `IoLimits`)**: `StripeDemand::seeds` orders by
///   `(DispatchPriority, seq)` and enforces global `IoLimits` + `SegmentBudget` 75% prefetch gate (`R3`, `R19`).
/// - **Gap 3 Closed (`ReadBatch` $O(1)$ Wake)**: Batched `SessionInbox::deliver_batch` routes directly
///   into single-allocation `ReadBatch` slots (`R12`, `S2`).
pub struct IoScheduler {
    limits: IoLimits,
    budget: Option<SegmentBudget>,
    registry: RwLock<Registry>,
    shards: ShardIndex,
    retained_stripes: Arc<reclaim::RetainedStripeIndex>,
    retired_reads: Mutex<HashMap<PhysicalReadId, PhysicalReadReservation, FxBuildHasher>>,
    ready_stripes: ready::ReadyStripes,
    forming_reads: PaddedUsize,
    in_flight_reads: PaddedUsize,
    pending_fetches: Arc<PaddedUsize>,
    in_flight_bytes: PaddedUsize,
    next_owner_id: AtomicU64,
    active_sessions: Arc<AtomicUsize>,
    drivers: drivers::Drivers,
    orphan_epoch: PaddedU64,
    metadata_cache: Arc<crate::io::MetadataCache>,
    adaptive_concurrency:
        Option<Mutex<crate::kernel::adaptive_concurrency::AdaptiveConcurrencyController>>,
    effective_concurrency_limit: AtomicUsize,
    logical_bytes_requested: PaddedU64,
    physical_bytes_read: PaddedU64,
    coalesced_waste_bytes: PaddedU64,
    physical_read_count: PaddedU64,
}

/// Lock-free I/O efficiency counters for an [`IoScheduler`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct IoSchedulerMetrics {
    pub logical_bytes_requested: u64,
    pub physical_bytes_read: u64,
    pub coalesced_waste_bytes: u64,
    pub physical_read_count: u64,
}

impl fmt::Debug for IoScheduler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IoScheduler")
            .field("limits", &self.limits)
            .field("in_flight_reads", &self.in_flight_reads())
            .field("in_flight_bytes", &self.in_flight_bytes())
            .field("formable_shards", &self.ready_stripes.len())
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
        let retained_stripes = Arc::new(reclaim::RetainedStripeIndex::default());
        if let Some(pool) = &budget {
            pool.register_cache(&retained_stripes);
        }
        Self {
            limits,
            budget,
            retained_stripes,
            registry: RwLock::new(Registry {
                by_id: HashMap::with_hasher(FxBuildHasher),
                by_identity: HashMap::with_hasher(FxBuildHasher),
                next_id: 1,
            }),
            shards: ShardIndex::default(),
            retired_reads: Mutex::new(HashMap::with_hasher(FxBuildHasher)),
            ready_stripes: ready::ReadyStripes::default(),
            forming_reads: PaddedUsize(AtomicUsize::new(0)),
            in_flight_reads: PaddedUsize(AtomicUsize::new(0)),
            pending_fetches: Arc::new(PaddedUsize(AtomicUsize::new(0))),
            in_flight_bytes: PaddedUsize(AtomicUsize::new(0)),
            next_owner_id: AtomicU64::new(1),
            active_sessions: Arc::new(AtomicUsize::new(0)),
            drivers: drivers::Drivers::default(),
            orphan_epoch: PaddedU64(AtomicU64::new(0)),
            metadata_cache: Arc::new(crate::io::MetadataCache::new()),
            adaptive_concurrency: None,
            effective_concurrency_limit: AtomicUsize::new(limits.concurrency),
            logical_bytes_requested: PaddedU64(AtomicU64::new(0)),
            physical_bytes_read: PaddedU64(AtomicU64::new(0)),
            coalesced_waste_bytes: PaddedU64(AtomicU64::new(0)),
            physical_read_count: PaddedU64(AtomicU64::new(0)),
        }
    }

    #[inline]
    pub(super) fn record_committed_read(
        &self,
        logical_bytes: u64,
        physical_bytes: u64,
        waste_bytes: u64,
    ) {
        self.logical_bytes_requested
            .0
            .fetch_add(logical_bytes, Ordering::Relaxed);
        self.physical_bytes_read
            .0
            .fetch_add(physical_bytes, Ordering::Relaxed);
        self.coalesced_waste_bytes
            .0
            .fetch_add(waste_bytes, Ordering::Relaxed);
        self.physical_read_count.0.fetch_add(1, Ordering::Relaxed);
    }

    /// Returns a lock-free snapshot of [`IoSchedulerMetrics`].
    #[must_use]
    pub fn metrics(&self) -> IoSchedulerMetrics {
        IoSchedulerMetrics {
            logical_bytes_requested: self.logical_bytes_requested.0.load(Ordering::Relaxed),
            physical_bytes_read: self.physical_bytes_read.0.load(Ordering::Relaxed),
            coalesced_waste_bytes: self.coalesced_waste_bytes.0.load(Ordering::Relaxed),
            physical_read_count: self.physical_read_count.0.load(Ordering::Relaxed),
        }
    }

    /// Enables sans-IO AIMD adaptive concurrency bounded within `[min_concurrency, self.limits.concurrency]`.
    #[must_use]
    pub fn with_adaptive_concurrency(mut self, min_concurrency: usize) -> Self {
        let cfg = crate::kernel::adaptive_concurrency::AdaptiveConcurrencyConfig::new(
            min_concurrency,
            self.limits.concurrency,
        );
        let initial = cfg.initial_concurrency;
        self.adaptive_concurrency = Some(Mutex::new(
            crate::kernel::adaptive_concurrency::AdaptiveConcurrencyController::new(cfg),
        ));
        self.effective_concurrency_limit = AtomicUsize::new(initial);
        self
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
            object_len_bytes: CachePadded(AtomicU64::new(
                spec.object_len_bytes.unwrap_or(u64::MAX),
            )),
            stripe_shift: stripe_shift_for_coalesce(
                spec.coalesce.map_or(1 << 20, |c| c.max_span_bytes),
            ),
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
        spec.object_len_bytes = shard.object_len();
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
    /// its live [`ObjectLatencyProfile`] (`rtt_ns`, `bandwidth_bytes_per_sec`) and [`crate::io::CoalesceConfig`],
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
                    let len = file_len
                        .or_else(|| shard.object_len())
                        .or(shard.spec.object_len_bytes);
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
            c.max_gap_bytes.clamp(MIN_TAIL_BYTES, HARD_MAX_TAIL_BYTES)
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
        if let Some(ctrl) = &self.adaptive_concurrency {
            let rtt_ns = if first_byte_ns > dispatch_ns {
                first_byte_ns - dispatch_ns
            } else {
                complete_ns.saturating_sub(dispatch_ns)
            };
            let next_limit = ctrl.lock().on_transfer_sample_ns(rtt_ns, complete_ns);
            self.effective_concurrency_limit
                .store(next_limit, Ordering::Relaxed);
        }
    }

    /// Records an explicit throttle signal (e.g. HTTP 429 or 503 SlowDown) for `id` at `now_ns: u64`,
    /// triggering multiplicative decrease in the adaptive concurrency controller if enabled.
    pub fn observe_throttle_ns(&self, _id: ObjectId, now_ns: u64) {
        if let Some(ctrl) = &self.adaptive_concurrency {
            let next_limit = ctrl.lock().on_throttle_ns(now_ns);
            self.effective_concurrency_limit
                .store(next_limit, Ordering::Relaxed);
        }
    }

    /// Returns the current effective concurrency limit (adaptive if enabled, otherwise `limits.concurrency`).
    #[inline]
    #[must_use]
    pub fn effective_concurrency(&self) -> usize {
        self.effective_concurrency_limit.load(Ordering::Relaxed)
    }

    /// Returns the smoothed EWMA RTT in nanoseconds for `id`, or `None` if unknown or unmeasured.
    #[inline]
    #[must_use]
    pub fn observed_rtt_ns(&self, id: ObjectId) -> Option<u64> {
        let rtt = self.shard(id)?.latency_rtt_ns.load(Ordering::Relaxed);
        (rtt > 0).then_some(rtt)
    }

    /// Unregisters an `ObjectId` from the scheduler, releasing any retained `Held` buffers,
    /// gap slabs and parked subscribers. The host must still call [`Self::complete`]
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

        let mut rejected = PendingNotifications::default();
        let unreg_err = Arc::new(vortex_err!("ObjectId {:?} unregistered", id));

        // Keep the old slot reachable by responses until every demand lock
        // has transferred its charges. Object IDs are never reused. A caller
        // that pinned the slot sees either the live group or a retired demand.
        for (sub_idx, sub) in shard.sub_shards.iter().enumerate() {
            let mut stripe_demand = self.retained_stripes.edit(
                &shard,
                sub_idx,
                sub.stripe_demand.lock(),
                &mut rejected.deferred,
                self.budget(),
            );
            stripe_demand.retired = true;
            // A concurrent completion can already own the physical
            // group. Its subscribers still leave with these notifications.
            rejected.driver_changed |=
                !stripe_demand.entries.is_empty() || !stripe_demand.gap_slabs.is_empty();
            stripe_demand.retained = 0;
            let slabs = std::mem::take(&mut stripe_demand.gap_slabs);
            let entries = std::mem::take(&mut stripe_demand.entries);
            stripe_demand.wanted_ranges.clear();
            stripe_demand.seeds = Default::default();

            if !stripe_demand.in_flight.is_empty() {
                rejected.orphaned = true;
                let mut retired = self.retired_reads.lock();
                for (seq, group) in stripe_demand.in_flight.drain() {
                    retired.insert(PhysicalReadId::pack(id, seq), group.reservation);
                }
            }
            self.reconcile(&shard, sub_idx, &mut stripe_demand);
            drop(stripe_demand);
            // Cached permits can wake a host that reenters complete(). Settle
            // them only after the ID handoff and outside every demand lock.
            for slab in slabs {
                rejected.deferred.slab(slab);
            }
            for (_, entry) in entries {
                if !entry.subscribers.is_empty() {
                    rejected.reject(entry.subscribers, Arc::clone(&unreg_err));
                }
                if let DemandEntryState::Held {
                    buffer, _permit, ..
                } = entry.state
                {
                    rejected.deferred.buffer(buffer, _permit);
                }
            }
        }
        self.shards.publish(id, None);
        rejected.finish(Some(self));
        true
    }

    pub(super) fn allocate_owner(&self) -> u64 {
        // Zero marks exhaustion. Never recycle a live scope or inbox.
        let id = self
            .next_owner_id
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .unwrap_or(0);
        assert_ne!(id, 0, "I/O owner identifiers exhausted");
        id
    }

    /// Creates a new RAII [`IoScope`] bound to this scheduler.
    #[must_use]
    pub fn scope(self: &Arc<Self>) -> IoScope {
        let id = ScopeId(self.allocate_owner());
        IoScope::new(id, Arc::clone(self))
    }

    /// Creates a new worker [`IoSession`] associated with `scope`.
    #[must_use]
    pub(super) fn session(&self, scope: &IoScope) -> IoSession {
        let id = SessionId(self.allocate_owner());
        IoSession::new(
            scope.scheduler(),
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
                // An index entry can share its backing with live outputs.
                bdp_headroom.min(budget.prefetch_headroom_bytes())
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

    /// Samples in-flight, forming and dispatchable work. Concurrent drivers
    /// can move work between these gauges. Use the driver waiter to park.
    #[inline]
    #[must_use]
    pub fn has_pending_io(&self) -> bool {
        self.in_flight_reads.0.load(Ordering::Acquire) > 0
            || self.forming_reads.0.load(Ordering::Acquire) > 0
            || self.ready_stripes.len() > 0
    }

    /// Lock-free check for whether new demand seeds are waiting to be formed by `take_reads`.
    #[inline]
    #[must_use]
    pub fn has_formable_io(&self) -> bool {
        self.ready_stripes.len() > 0
    }

    /// Pricing hint for work that can advance a consumer. Count published
    /// subscribers across queueing, coalescing and retries. Passive
    /// cache hints and unacknowledged orphan transfers have no waiting consumer.
    pub(crate) fn has_live_io(&self) -> bool {
        self.pending_fetches.0.load(Ordering::Acquire) != 0
    }

    /// Observe driver progress, including the end of provisional demand.
    /// Capture before draining. A read blocked on funding arranges its own
    /// refund wake. Cooperative workers can instead use [`Self::register_dispatch`].
    #[must_use]
    pub fn driver_waiter(&self) -> Waiter {
        self.drivers.observer()
    }

    /// Wakes any task waiting on [`Self::driver_waiter`] (for example when shutting down a shared
    /// multi-worker I/O pump).
    pub fn notify_driver(&self) {
        self.drivers.ready();
    }

    /// Returns the known byte length of `object_id` if provided at registration or resolved via a `Suffix` read.
    #[must_use]
    pub fn object_len(&self, object_id: ObjectId) -> Option<u64> {
        self.shard(object_id)?.object_len()
    }

    /// Reconcile a length supplied by a later binding of the same identity
    /// with concurrent discovery and any already accepted length.
    pub fn check_object_len(&self, object_id: ObjectId, size: u64) -> VortexResult<()> {
        let shard = self
            .shard(object_id)
            .ok_or_else(|| vortex_err!("unregistered object {object_id:?}"))?;
        vortex_ensure!(
            shard.accept_length(size),
            "conflicting length for registered object {object_id:?}"
        );
        Ok(())
    }

    /// Confirm an addressed host response before making its bytes available
    /// to other readers. Discovery and ordinary completion share the same
    /// one-way extent decision, even when the responses race on different stripes.
    /// This does not acknowledge or release the physical read.
    #[must_use]
    pub fn confirm_cache_extent(&self, read: &PhysicalRead, result: &PhysicalReadResult) -> bool {
        let Some(shard) = self.shard(read.object) else {
            return false;
        };
        let Some(bytes) = result.bytes.as_host_opt() else {
            return false;
        };
        let Some(size) = result.object_len_bytes.or_else(|| shard.object_len()) else {
            return false;
        };
        read.placement.is_host()
            && result.aligned_host(read.read)
            && shard.spec.identity == read.identity
            && read
                .read
                .response_range(Some(size))
                .is_some_and(|r| r.end - r.start == bytes.len() as u64)
            && shard.accept_length(size)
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
}
