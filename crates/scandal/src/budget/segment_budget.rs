//! Relaxed segment-only `SegmentBudget` with Global Pioneer overshoot & 75% Prefetch gate (`R3`, `R4`, `S0`, `S9`).

use std::cmp::Ordering as CmpOrdering;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use parking_lot::{Mutex, RwLock};
use rustc_hash::FxHashMap;
use vortex_array::buffer::BufferHandle;
use vortex_error::VortexResult;

use crate::io::{DeviceId, MemoryPlacement};
use crate::sync::{WaitQueue, Waiter};

use super::segment_cache::{CacheKey, SegmentCache};

/// Pluggable host memory accounting callback bridging [`SegmentBudget`] Host RAM reservations
/// (`in_use_bytes` + `SegmentCache` + external `CachedPermit`s) into an embedding engine's
/// unified memory pool (e.g. DataFusion's `FairSpillPool` / `GreedyMemoryPool`).
///
/// Implementations must be non-blocking (`Send + Sync + 'static`, zero `.await` or syscalls).
pub trait HostMemoryAccountant: fmt::Debug + Send + Sync + 'static {
    /// Attempts to reserve `bytes` from the external host memory pool.
    fn try_grow(&self, bytes: usize) -> VortexResult<()>;

    /// Releases `bytes` previously reserved via [`Self::try_grow`] back to the external host memory pool.
    fn shrink(&self, bytes: usize);
}

/// Deterministic Global Pioneer rank `(row_start, depth)` (`DESIGN.md` §4.2, `R3`, `S0`).
///
/// Orders active workers lexicographically by `(row_start ASC, depth DESC)` so the worker holding
/// the lowest logical `row_start` — and deepest nested step (e.g., `NeedElements` at `depth=1`
/// ahead of `NeedOffsets` at `depth=0` for the same parent range) — is uniquely elected the
/// Global Pioneer and guaranteed forward progress without deadlock even on tiny budgets (`2 MiB`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct PioneerKey {
    pub row_start: u64,
    pub depth: u16,
    pub worker_id: u32,
}

impl PioneerKey {
    /// Constructs a `PioneerKey` for `(row_start, depth, worker_id)`.
    #[must_use]
    pub const fn new(row_start: u64, depth: u16, worker_id: u32) -> Self {
        Self {
            row_start,
            depth,
            worker_id,
        }
    }

    #[inline]
    const fn sort_tuple(self) -> (u64, u16, u32) {
        // Higher `depth` wins on identical `row_start`, so invert `depth`.
        (self.row_start, u16::MAX - self.depth, self.worker_id)
    }
}

impl Ord for PioneerKey {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        self.sort_tuple().cmp(&other.sort_tuple())
    }
}

impl PartialOrd for PioneerKey {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

/// Acquisition intent against [`SegmentBudget`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum BudgetIntent {
    /// Required demand read by a worker carrying `PioneerKey` (eligible for Global Pioneer overshoot).
    Demand(PioneerKey),
    /// Non-pioneer demand read without an active morsel rank.
    BackgroundDemand,
    /// Speculative prefetch — strictly declined above 75% budget utilization (`R3`).
    Prefetch,
}

/// Outcome of attempting to acquire raw segment bytes from [`SegmentBudget`].
#[derive(Debug)]
pub enum BudgetAcquire {
    /// Permit granted (either within capacity or via Global Pioneer overshoot after cache eviction).
    Granted(SegmentPermit),
    /// Speculative `Prefetch` declined (> 75% utilization or insufficient free bytes).
    Declined,
    /// Demand stalled on `in_use_bytes`; wake via epoch-checked [`Waiter`] when permits release.
    Blocked(Waiter),
}

#[repr(align(128))]
struct PaddedAtomicUsize(AtomicUsize);

impl PaddedAtomicUsize {
    const fn new(v: usize) -> Self {
        Self(AtomicUsize::new(v))
    }
}

struct PioneerRegistry {
    /// Count of active registrations per `PioneerKey` (min key = current Global Pioneer).
    active: BTreeMap<PioneerKey, u32>,
}

struct DevicePool {
    capacity_bytes: usize,
    prefetch_ceiling_bytes: usize,
    in_use_bytes: PaddedAtomicUsize,
    external_cached_bytes: PaddedAtomicUsize,
}

impl DevicePool {
    const fn new(capacity_bytes: usize) -> Self {
        let prefetch_ceiling_bytes = capacity_bytes.saturating_sub(capacity_bytes / 4);
        Self {
            capacity_bytes,
            prefetch_ceiling_bytes,
            in_use_bytes: PaddedAtomicUsize::new(0),
            external_cached_bytes: PaddedAtomicUsize::new(0),
        }
    }
}

type AuxCacheEvictor = Arc<dyn Fn(usize) -> usize + Send + Sync>;

const ACCOUNTANT_QUANTUM: usize = 4 * 1024 * 1024;
const MIN_QUANTUM_CAPACITY: usize = 32 * 1024 * 1024;
const TLS_MIN_CAPACITY: usize = 64 * 1024 * 1024;
const TLS_LOCAL_CAP: usize = 16 * 1024 * 1024;

#[cfg(not(all(loom, feature = "loom")))]
#[inline]
fn tls_local_cap(capacity_bytes: usize) -> usize {
    (capacity_bytes / 128).min(TLS_LOCAL_CAP)
}

#[cfg(not(all(loom, feature = "loom")))]
#[inline]
fn tls_local_refill(local_cap: usize) -> usize {
    (local_cap / 2).max(64 * 1024)
}

static NEXT_BUDGET_ID: AtomicU64 = AtomicU64::new(1);

#[inline]
const fn accountant_quantum_for(capacity_bytes: usize) -> usize {
    if capacity_bytes >= MIN_QUANTUM_CAPACITY && capacity_bytes < usize::MAX {
        ACCOUNTANT_QUANTUM
    } else {
        1
    }
}

struct SegmentBudgetInner {
    budget_id: u64,
    capacity_bytes: usize,
    prefetch_ceiling_bytes: usize,
    in_use_bytes: PaddedAtomicUsize,
    external_cached_bytes: PaddedAtomicUsize,
    accounted_raw_bytes: PaddedAtomicUsize,
    accountant_reported_bytes: PaddedAtomicUsize,
    accountant_quantum: usize,
    accountant_lock: Mutex<()>,
    accountant: Option<Arc<dyn HostMemoryAccountant>>,
    aux_evictor: RwLock<Option<AuxCacheEvictor>>,
    reserve_host_io: bool,
    device_pools: RwLock<FxHashMap<DeviceId, Arc<DevicePool>>>,
    pioneers: Mutex<PioneerRegistry>,
    cache: SegmentCache,
    queue: WaitQueue,
}

impl SegmentBudgetInner {
    fn release_host_global(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        SegmentBudget::saturating_sub_atomic(&self.in_use_bytes.0, bytes);
        self.accountant_shrink(bytes);
        let _ = self.queue.notify_all();
    }

    fn accountant_grow(&self, bytes: usize) -> VortexResult<()> {
        let Some(acc) = &self.accountant else {
            return Ok(());
        };
        if bytes == 0 {
            return Ok(());
        }
        let mut raw = self.accounted_raw_bytes.0.load(Ordering::Acquire);
        loop {
            let reported = self.accountant_reported_bytes.0.load(Ordering::Acquire);
            let Some(new_raw) = raw.checked_add(bytes) else {
                break;
            };
            if new_raw > reported {
                break;
            }
            match self.accounted_raw_bytes.0.compare_exchange_weak(
                raw,
                new_raw,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => raw = actual,
            }
        }
        let _guard = self.accountant_lock.lock();
        let raw = self.accounted_raw_bytes.0.load(Ordering::Acquire);
        let reported = self.accountant_reported_bytes.0.load(Ordering::Acquire);
        let new_raw = raw.saturating_add(bytes);
        if new_raw <= reported {
            self.accounted_raw_bytes
                .0
                .fetch_add(bytes, Ordering::AcqRel);
            return Ok(());
        }
        let quantum = self.accountant_quantum.max(1);
        let target = new_raw
            .checked_add(quantum - 1)
            .map_or(new_raw, |v| (v / quantum) * quantum);
        let delta = target - reported;
        match acc.try_grow(delta) {
            Ok(()) => {
                self.accountant_reported_bytes
                    .0
                    .store(target, Ordering::Release);
                self.accounted_raw_bytes
                    .0
                    .fetch_add(bytes, Ordering::AcqRel);
                Ok(())
            }
            Err(err) => {
                let exact_delta = new_raw - reported;
                if exact_delta < delta && acc.try_grow(exact_delta).is_ok() {
                    self.accountant_reported_bytes
                        .0
                        .store(new_raw, Ordering::Release);
                    self.accounted_raw_bytes
                        .0
                        .fetch_add(bytes, Ordering::AcqRel);
                    return Ok(());
                }
                Err(err)
            }
        }
    }

    fn accountant_shrink(&self, bytes: usize) {
        let Some(acc) = &self.accountant else {
            return;
        };
        if bytes == 0 {
            return;
        }
        let taken = SegmentBudget::take_up_to_atomic(&self.accounted_raw_bytes.0, bytes);
        if taken == 0 {
            return;
        }
        let new_raw = self.accounted_raw_bytes.0.load(Ordering::Acquire);
        let reported = self.accountant_reported_bytes.0.load(Ordering::Acquire);
        if new_raw > 0 && reported.saturating_sub(new_raw) < self.accountant_quantum {
            return;
        }
        let _guard = self.accountant_lock.lock();
        let raw = self.accounted_raw_bytes.0.load(Ordering::Acquire);
        let reported = self.accountant_reported_bytes.0.load(Ordering::Acquire);
        let target = if raw == 0 {
            0
        } else {
            let quantum = self.accountant_quantum.max(1);
            raw.checked_add(quantum - 1)
                .map_or(raw, |v| (v / quantum) * quantum)
        };
        if reported > target {
            let delta = reported - target;
            acc.shrink(delta);
            self.accountant_reported_bytes
                .0
                .store(target, Ordering::Release);
        }
    }
}

impl Drop for SegmentBudgetInner {
    fn drop(&mut self) {
        let reclaimed = self.cache.clear();
        if reclaimed > 0 {
            self.accountant_shrink(reclaimed);
        }
        if let Some(acc) = &self.accountant {
            let rem = self.accountant_reported_bytes.0.swap(0, Ordering::AcqRel);
            if rem > 0 {
                acc.shrink(rem);
            }
        }
    }
}

/// Relaxed segment-only memory budget (`DESIGN.md` §0.7, §4.2, `R3`, `R4`, `S0`, `S9`).
///
/// Tracks **only** `in_use_bytes + cached_bytes` for raw segments (no decoded-array upgrade
/// deadlocks):
/// 1. `Prefetch` declines immediately whenever `in_use_bytes + cached_bytes + bytes > 75% * capacity`.
/// 2. Demand evicts LRU `SegmentCache` (`cached_bytes`) on pressure before stalling.
/// 3. The single Global Pioneer (lowest `(row_start, depth)`) evicts all remaining `cached_bytes`
///    and may overshoot `capacity_bytes` so tight budgets (`2 MiB`, 16 workers) never deadlock
///    (while strictly respecting any attached [`HostMemoryAccountant`] hard ceiling).
#[derive(Clone)]
pub struct SegmentBudget {
    inner: Arc<SegmentBudgetInner>,
}

impl fmt::Debug for SegmentBudget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentBudget")
            .field("capacity_bytes", &self.capacity_bytes())
            .field("in_use_bytes", &self.in_use_bytes())
            .field("cached_bytes", &self.cached_bytes())
            .field("has_accountant", &self.inner.accountant.is_some())
            .finish()
    }
}

impl SegmentBudget {
    /// Creates a `SegmentBudget` capped at `capacity_bytes` (with single-cached-item cap `capacity_bytes / 4`).
    #[must_use]
    pub fn new(capacity_bytes: usize) -> Self {
        let prefetch_ceiling_bytes = capacity_bytes.saturating_sub(capacity_bytes / 4);
        let max_single_cached = (capacity_bytes / 4).max(4096);
        Self {
            inner: Arc::new(SegmentBudgetInner {
                budget_id: NEXT_BUDGET_ID.fetch_add(1, Ordering::Relaxed),
                capacity_bytes,
                prefetch_ceiling_bytes,
                in_use_bytes: PaddedAtomicUsize::new(0),
                external_cached_bytes: PaddedAtomicUsize::new(0),
                accounted_raw_bytes: PaddedAtomicUsize::new(0),
                accountant_reported_bytes: PaddedAtomicUsize::new(0),
                accountant_quantum: accountant_quantum_for(capacity_bytes),
                accountant_lock: Mutex::new(()),
                accountant: None,
                aux_evictor: RwLock::new(None),
                reserve_host_io: capacity_bytes < usize::MAX,
                device_pools: RwLock::new(FxHashMap::default()),
                pioneers: Mutex::new(PioneerRegistry {
                    active: BTreeMap::new(),
                }),
                cache: SegmentCache::new(max_single_cached),
                queue: WaitQueue::new(),
            }),
        }
    }

    /// Attaches an external [`HostMemoryAccountant`] (e.g. DataFusion's `MemoryPool` adapter) and
    /// enables Reserve-Before-Dispatch for Host physical I/O in `IoScheduler`.
    #[must_use]
    pub fn with_accountant(mut self, accountant: Arc<dyn HostMemoryAccountant>) -> Self {
        let _ = self.clear_cache();
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.accountant = Some(accountant);
            inner.reserve_host_io = true;
            return self;
        }
        let max_single_cached = (self.inner.capacity_bytes / 4).max(4096);
        let device_pools = self.inner.device_pools.read().clone();
        Self {
            inner: Arc::new(SegmentBudgetInner {
                budget_id: NEXT_BUDGET_ID.fetch_add(1, Ordering::Relaxed),
                capacity_bytes: self.inner.capacity_bytes,
                prefetch_ceiling_bytes: self.inner.prefetch_ceiling_bytes,
                in_use_bytes: PaddedAtomicUsize::new(0),
                external_cached_bytes: PaddedAtomicUsize::new(0),
                accounted_raw_bytes: PaddedAtomicUsize::new(0),
                accountant_reported_bytes: PaddedAtomicUsize::new(0),
                accountant_quantum: self.inner.accountant_quantum,
                accountant_lock: Mutex::new(()),
                accountant: Some(accountant),
                aux_evictor: RwLock::new(self.inner.aux_evictor.read().clone()),
                reserve_host_io: true,
                device_pools: RwLock::new(device_pools),
                pioneers: Mutex::new(PioneerRegistry {
                    active: BTreeMap::new(),
                }),
                cache: SegmentCache::new(max_single_cached),
                queue: WaitQueue::new(),
            }),
        }
    }

    /// Returns the attached [`HostMemoryAccountant`], if any.
    #[must_use]
    pub fn accountant(&self) -> Option<&Arc<dyn HostMemoryAccountant>> {
        self.inner.accountant.as_ref()
    }

    /// Registers an auxiliary cache eviction callback (e.g. `ScandalRuntime`'s `S3FifoCache`)
    /// invoked when the external [`HostMemoryAccountant`] pushes back on a Host reservation.
    #[allow(dead_code)]
    pub(crate) fn set_aux_evictor(&self, evictor: AuxCacheEvictor) {
        *self.inner.aux_evictor.write() = Some(evictor);
    }

    fn evict_aux_cache(&self, target_bytes: usize) -> usize {
        let evictor_opt = self.inner.aux_evictor.read().clone();
        match evictor_opt {
            Some(evict) => evict(target_bytes),
            None => 0,
        }
    }

    /// Enables or disables Reserve-Before-Dispatch for `MemoryPlacement::Host` physical reads in
    /// `IoScheduler` (enabled automatically by [`Self::with_accountant`] and `ScandalRuntime`).
    #[must_use]
    pub fn with_host_io_reservation(mut self, enabled: bool) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.reserve_host_io = enabled || inner.accountant.is_some();
            return self;
        }
        let max_single_cached = (self.inner.capacity_bytes / 4).max(4096);
        let device_pools = self.inner.device_pools.read().clone();
        Self {
            inner: Arc::new(SegmentBudgetInner {
                budget_id: NEXT_BUDGET_ID.fetch_add(1, Ordering::Relaxed),
                capacity_bytes: self.inner.capacity_bytes,
                prefetch_ceiling_bytes: self.inner.prefetch_ceiling_bytes,
                in_use_bytes: PaddedAtomicUsize::new(0),
                external_cached_bytes: PaddedAtomicUsize::new(0),
                accounted_raw_bytes: PaddedAtomicUsize::new(0),
                accountant_reported_bytes: PaddedAtomicUsize::new(0),
                accountant_quantum: self.inner.accountant_quantum,
                accountant_lock: Mutex::new(()),
                accountant: self.inner.accountant.clone(),
                aux_evictor: RwLock::new(self.inner.aux_evictor.read().clone()),
                reserve_host_io: enabled || self.inner.accountant.is_some(),
                device_pools: RwLock::new(device_pools),
                pioneers: Mutex::new(PioneerRegistry {
                    active: BTreeMap::new(),
                }),
                cache: SegmentCache::new(max_single_cached),
                queue: WaitQueue::new(),
            }),
        }
    }

    /// Returns `true` when `IoScheduler` should reserve `MemoryPlacement::Host` physical reads
    /// against this budget before dispatch.
    #[inline]
    #[must_use]
    pub fn reserves_host_io(&self) -> bool {
        self.inner.reserve_host_io
    }

    /// Configured soft/hard capacity in bytes.
    #[must_use]
    pub fn capacity_bytes(&self) -> usize {
        self.inner.capacity_bytes
    }

    /// Bytes currently held by active [`SegmentPermit`]s (`in_use_bytes`).
    #[inline]
    #[must_use]
    pub fn in_use_bytes(&self) -> usize {
        self.inner.in_use_bytes.0.load(Ordering::Acquire)
    }

    /// Bytes currently retained in the attached [`SegmentCache`] + external `Held` slices (`cached_bytes`).
    #[inline]
    #[must_use]
    pub fn cached_bytes(&self) -> usize {
        self.inner
            .cache
            .cached_bytes()
            .saturating_add(self.inner.external_cached_bytes.0.load(Ordering::Acquire))
    }

    /// Bytes currently retained via external [`CachedPermit`]s (e.g. `IoScheduler` `EntryState::Held`).
    #[inline]
    #[must_use]
    pub fn external_cached_bytes(&self) -> usize {
        self.inner.external_cached_bytes.0.load(Ordering::Acquire)
    }

    /// Read-only fast check for whether a speculative `Prefetch` of `bytes` fits below the 75% ceiling
    /// (never mutates atomics or fires wakeup queues!).
    #[inline]
    #[must_use]
    pub fn allows_prefetch(&self, bytes: usize) -> bool {
        self.total_bytes().saturating_add(bytes) <= self.inner.prefetch_ceiling_bytes
    }

    /// Lock-free remaining byte headroom below the 75% Host prefetch ceiling (`R3`).
    #[inline]
    #[must_use]
    pub fn prefetch_headroom_bytes(&self) -> usize {
        self.inner
            .prefetch_ceiling_bytes
            .saturating_sub(self.total_bytes())
    }

    /// Read-only fast check for whether a speculative `Prefetch` of `bytes` on `placement` fits
    /// below the corresponding Host or Device 75% ceiling.
    #[inline]
    #[must_use]
    pub fn allows_prefetch_for(&self, bytes: usize, placement: MemoryPlacement) -> bool {
        match placement {
            MemoryPlacement::Host => self.allows_prefetch(bytes),
            MemoryPlacement::Device(dev) => {
                let pools = self.inner.device_pools.read();
                match pools.get(&dev) {
                    Some(pool) => {
                        let used =
                            pool.in_use_bytes.0.load(Ordering::Acquire).saturating_add(
                                pool.external_cached_bytes.0.load(Ordering::Acquire),
                            );
                        used.saturating_add(bytes) <= pool.prefetch_ceiling_bytes
                    }
                    None => true,
                }
            }
        }
    }

    /// Configures a dedicated per-device VRAM byte ceiling (`max_bytes`) for `device_id`.
    #[must_use]
    pub fn with_device_limit(self, device_id: DeviceId, max_bytes: usize) -> Self {
        self.set_device_limit(device_id, max_bytes);
        self
    }

    /// Sets or updates a dedicated per-device VRAM byte ceiling (`max_bytes`) for `device_id`.
    pub fn set_device_limit(&self, device_id: DeviceId, max_bytes: usize) {
        self.inner
            .device_pools
            .write()
            .insert(device_id, Arc::new(DevicePool::new(max_bytes)));
    }

    /// Configured byte ceiling for `device_id`, if registered via [`Self::with_device_limit`].
    #[must_use]
    pub fn device_capacity_bytes(&self, device_id: DeviceId) -> Option<usize> {
        self.inner
            .device_pools
            .read()
            .get(&device_id)
            .map(|p| p.capacity_bytes)
    }

    /// Device VRAM bytes currently in use (`in_use_bytes`) on `device_id`.
    #[must_use]
    pub fn device_in_use_bytes(&self, device_id: DeviceId) -> usize {
        self.inner
            .device_pools
            .read()
            .get(&device_id)
            .map_or(0, |p| p.in_use_bytes.0.load(Ordering::Acquire))
    }

    /// Device VRAM bytes currently retained as external `Held` slices on `device_id`.
    #[must_use]
    pub fn device_cached_bytes(&self, device_id: DeviceId) -> usize {
        self.inner
            .device_pools
            .read()
            .get(&device_id)
            .map_or(0, |p| p.external_cached_bytes.0.load(Ordering::Acquire))
    }

    /// Attempts a raw non-RAII byte reservation on `placement` (`Host` or `Device(DeviceId)`),
    /// returning `true` if `bytes` fit within the configured ceiling (and external [`HostMemoryAccountant`]).
    ///
    /// Pair with [`Self::release_for`] (or prefer RAII [`Self::try_acquire_for`]!).
    pub fn try_reserve_for(&self, bytes: usize, placement: MemoryPlacement) -> bool {
        if bytes == 0 {
            return true;
        }
        match placement {
            MemoryPlacement::Host => {
                #[cfg(not(all(loom, feature = "loom")))]
                if self.inner.capacity_bytes >= TLS_MIN_CAPACITY
                    && self.inner.capacity_bytes < usize::MAX
                {
                    let local_cap = tls_local_cap(self.inner.capacity_bytes);
                    if bytes <= local_cap {
                        if tls_cache::try_reserve(self.inner.budget_id, bytes) {
                            return true;
                        }
                        let local_refill = tls_local_refill(local_cap);
                        let refill = bytes.max(local_refill);
                        if matches!(self.try_reserve_host_checked(refill, false), Ok(true)) {
                            tls_cache::stash_extra(
                                &self.inner,
                                refill - bytes,
                                local_cap,
                                local_refill,
                            );
                            return true;
                        }
                    }
                }
                matches!(self.try_reserve_host_checked(bytes, false), Ok(true))
            }
            MemoryPlacement::Device(dev) => {
                let pool_opt = self.inner.device_pools.read().get(&dev).cloned();
                match pool_opt {
                    Some(pool) => Self::try_reserve_device_pool(&pool, bytes, pool.capacity_bytes),
                    None => true,
                }
            }
        }
    }

    /// Attempts a raw non-RAII Host RAM reservation, distinguishing temporary backpressure (`Ok(false)`)
    /// from hard [`HostMemoryAccountant`] rejection when no active or cached Host bytes remain (`Err(err)`).
    pub fn try_reserve_host_checked(
        &self,
        bytes: usize,
        allow_soft_overshoot: bool,
    ) -> VortexResult<bool> {
        if bytes == 0 {
            return Ok(true);
        }

        #[cfg(not(all(loom, feature = "loom")))]
        if !allow_soft_overshoot
            && self.inner.capacity_bytes >= TLS_MIN_CAPACITY
            && self.inner.capacity_bytes < usize::MAX
            && bytes <= tls_local_cap(self.inner.capacity_bytes)
            && tls_cache::try_reserve(self.inner.budget_id, bytes)
        {
            return Ok(true);
        }

        let mut last_acc_err = None;
        match self.try_reserve_within_cap_checked(bytes, self.inner.capacity_bytes) {
            Ok(Some(_)) => return Ok(true),
            Ok(None) => {}
            Err(e) => last_acc_err = Some(e),
        }

        let cache_held = self.inner.cache.cached_bytes();
        if cache_held > 0 {
            let needed = self
                .total_bytes()
                .saturating_add(bytes)
                .saturating_sub(self.inner.capacity_bytes)
                .max(bytes);
            let _ = self.evict_lru_cache(needed.min(cache_held));
            match self.try_reserve_within_cap_checked(bytes, self.inner.capacity_bytes) {
                Ok(Some(_)) => return Ok(true),
                Ok(None) => {}
                Err(e) => last_acc_err = Some(e),
            }
        }

        if last_acc_err.is_some() && self.evict_aux_cache(bytes) > 0 {
            last_acc_err = None;
            match self.try_reserve_within_cap_checked(bytes, self.inner.capacity_bytes) {
                Ok(Some(_)) => return Ok(true),
                Ok(None) => {}
                Err(e) => last_acc_err = Some(e),
            }
        }

        if allow_soft_overshoot {
            let _ = self.clear_cache();
            let _ = self.evict_aux_cache(bytes);
            if self.inner.accountant.is_some() {
                match self.inner.accountant_grow(bytes) {
                    Ok(()) => {
                        self.inner.in_use_bytes.0.fetch_add(bytes, Ordering::AcqRel);
                        return Ok(true);
                    }
                    Err(err) => {
                        if self.in_use_bytes() == 0 && self.cached_bytes() == 0 {
                            return Err(err);
                        }
                        return Ok(false);
                    }
                }
            }
            self.inner.in_use_bytes.0.fetch_add(bytes, Ordering::AcqRel);
            return Ok(true);
        }

        #[cfg(not(all(loom, feature = "loom")))]
        {
            let flushed = tls_cache::take_all(self.inner.budget_id);
            if flushed > 0 {
                self.inner.release_host_global(flushed);
            }
        }

        if let Some(err) = last_acc_err
            && self.in_use_bytes() == 0
            && self.cached_bytes() == 0
        {
            return Err(err);
        }

        Ok(false)
    }

    /// Releases `bytes` previously reserved via [`Self::try_reserve_for`] / [`Self::try_reserve_host_checked`]
    /// on `placement`, waking any blocked [`Waiter`]s and shrinking [`HostMemoryAccountant`].
    pub fn release_for(&self, bytes: usize, placement: MemoryPlacement) {
        if bytes == 0 {
            return;
        }
        match placement {
            MemoryPlacement::Host => {
                #[cfg(not(all(loom, feature = "loom")))]
                if self.inner.capacity_bytes >= TLS_MIN_CAPACITY
                    && self.inner.capacity_bytes < usize::MAX
                {
                    let local_cap = tls_local_cap(self.inner.capacity_bytes);
                    if bytes <= local_cap
                        && self.inner.queue.waiter_count() == 0
                        && self.inner.in_use_bytes.0.load(Ordering::Relaxed)
                            < self.inner.capacity_bytes / 2
                    {
                        tls_cache::release(
                            &self.inner,
                            bytes,
                            local_cap,
                            tls_local_refill(local_cap),
                        );
                        return;
                    }
                    let flushed = tls_cache::take_all(self.inner.budget_id);
                    self.inner
                        .release_host_global(bytes.saturating_add(flushed));
                    return;
                }
                self.inner.release_host_global(bytes);
            }
            MemoryPlacement::Device(dev) => {
                if let Some(pool) = self.inner.device_pools.read().get(&dev).cloned() {
                    Self::saturating_sub_atomic(&pool.in_use_bytes.0, bytes);
                    let _ = self.inner.queue.notify_all();
                }
            }
        }
    }

    /// Checked variant of [`Self::force_reserve_for`] that evicts cached and auxiliary buffers on
    /// [`HostMemoryAccountant`] pressure and surfaces hard `try_grow` errors instead of silently
    /// creating unaccounted Host reservations.
    pub fn try_force_reserve_for(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
    ) -> VortexResult<()> {
        if bytes == 0 {
            return Ok(());
        }
        match placement {
            MemoryPlacement::Host => {
                if self.inner.accountant_grow(bytes).is_err() {
                    let _ = self.clear_cache();
                    let _ = self.evict_aux_cache(bytes);
                    self.inner.accountant_grow(bytes)?;
                }
                self.inner.in_use_bytes.0.fetch_add(bytes, Ordering::AcqRel);
                Ok(())
            }
            MemoryPlacement::Device(dev) => {
                if let Some(pool) = self.inner.device_pools.read().get(&dev).cloned() {
                    pool.in_use_bytes.0.fetch_add(bytes, Ordering::AcqRel);
                }
                Ok(())
            }
        }
    }

    /// Unconditionally adds `bytes` to `in_use_bytes` on `placement` (e.g., Global Pioneer overshoot
    /// in `IoScheduler` before dispatch, paired with [`Self::release_for`]).
    ///
    /// Evicts cached and auxiliary buffers first if an attached [`HostMemoryAccountant`] pushes back.
    pub(crate) fn force_reserve_for(&self, bytes: usize, placement: MemoryPlacement) {
        if bytes == 0 {
            return;
        }
        match placement {
            MemoryPlacement::Host => {
                if self.inner.accountant_grow(bytes).is_err() {
                    let _ = self.clear_cache();
                    let _ = self.evict_aux_cache(bytes);
                    let _ = self.inner.accountant_grow(bytes);
                }
                self.inner.in_use_bytes.0.fetch_add(bytes, Ordering::AcqRel);
            }
            MemoryPlacement::Device(dev) => {
                if let Some(pool) = self.inner.device_pools.read().get(&dev).cloned() {
                    pool.in_use_bytes.0.fetch_add(bytes, Ordering::AcqRel);
                }
            }
        }
    }

    /// Epoch-checked [`Waiter`] notified whenever Host or Device bytes release or Pioneer rank shifts.
    #[must_use]
    pub fn waiter(&self) -> Waiter {
        self.inner.queue.waiter()
    }

    /// Total tracked raw segment bytes (`in_use_bytes + cached_bytes`).
    #[must_use]
    pub fn total_bytes(&self) -> usize {
        self.in_use_bytes().saturating_add(self.cached_bytes())
    }

    /// Accesses the detached LRU [`SegmentCache`] governed by this budget.
    #[must_use]
    pub fn cache(&self) -> &SegmentCache {
        &self.inner.cache
    }

    /// Registers an active worker/morsel rank in the Pioneer set, returning an RAII [`PioneerGuard`].
    #[must_use]
    pub fn register_pioneer(&self, key: PioneerKey) -> PioneerGuard {
        {
            let mut reg = self.inner.pioneers.lock();
            *reg.active.entry(key).or_insert(0) += 1;
        }
        PioneerGuard {
            inner: Arc::clone(&self.inner),
            key,
            released: false,
        }
    }

    /// Returns `true` if `candidate` is currently at or ahead of the Global Pioneer rank.
    #[must_use]
    pub fn is_global_pioneer(&self, candidate: PioneerKey) -> bool {
        let reg = self.inner.pioneers.lock();
        match reg.active.keys().next().copied() {
            Some(min_key) => candidate <= min_key,
            None => true,
        }
    }

    /// Returns the current Global Pioneer key, if any worker is registered.
    #[must_use]
    pub fn current_pioneer(&self) -> Option<PioneerKey> {
        self.inner.pioneers.lock().active.keys().next().copied()
    }

    /// Attempts to reserve `bytes` under `intent` on Host RAM, surfacing hard [`HostMemoryAccountant`]
    /// errors when no active `in_use_bytes` remain to release memory (`Err(err)`), or returning
    /// `Ok(BudgetAcquire::Blocked(waiter))` when backpressured behind active permits.
    pub fn try_acquire_checked(
        &self,
        bytes: usize,
        intent: BudgetIntent,
    ) -> VortexResult<BudgetAcquire> {
        self.try_acquire_for_checked(bytes, MemoryPlacement::Host, intent)
    }

    /// Attempts to reserve `bytes` under `intent` on Host RAM.
    pub fn try_acquire(&self, bytes: usize, intent: BudgetIntent) -> BudgetAcquire {
        self.try_acquire_for(bytes, MemoryPlacement::Host, intent)
    }

    /// Attempts to reserve `bytes` under `intent` on `placement` (`Host` RAM or `Device(DeviceId)` VRAM),
    /// enforcing per-device byte ceilings, 75% `Prefetch` gates, and Global Pioneer deadlock freedom!
    pub fn try_acquire_for(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
        intent: BudgetIntent,
    ) -> BudgetAcquire {
        match self.try_acquire_for_checked(bytes, placement, intent) {
            Ok(outcome) => outcome,
            Err(_) => {
                if matches!(intent, BudgetIntent::Prefetch) {
                    BudgetAcquire::Declined
                } else {
                    BudgetAcquire::Blocked(self.inner.queue.waiter())
                }
            }
        }
    }

    /// Checked variant of [`Self::try_acquire_for`] that surfaces hard [`HostMemoryAccountant`]
    /// rejection (`Err(err)`) when `in_use_bytes == 0` and all cached segments have been evicted.
    pub fn try_acquire_for_checked(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
        intent: BudgetIntent,
    ) -> VortexResult<BudgetAcquire> {
        if bytes == 0 {
            return Ok(BudgetAcquire::Granted(SegmentPermit {
                inner: Arc::clone(&self.inner),
                bytes: 0,
                placement,
                accounted: false,
            }));
        }

        if let MemoryPlacement::Device(dev) = placement {
            let pool_opt = self.inner.device_pools.read().get(&dev).cloned();
            let Some(pool) = pool_opt else {
                return Ok(BudgetAcquire::Granted(SegmentPermit {
                    inner: Arc::clone(&self.inner),
                    bytes,
                    placement,
                    accounted: false,
                }));
            };
            if matches!(intent, BudgetIntent::Prefetch) {
                if Self::try_reserve_device_pool(&pool, bytes, pool.prefetch_ceiling_bytes) {
                    return Ok(BudgetAcquire::Granted(SegmentPermit {
                        inner: Arc::clone(&self.inner),
                        bytes,
                        placement,
                        accounted: false,
                    }));
                }
                return Ok(BudgetAcquire::Declined);
            }
            if Self::try_reserve_device_pool(&pool, bytes, pool.capacity_bytes) {
                return Ok(BudgetAcquire::Granted(SegmentPermit {
                    inner: Arc::clone(&self.inner),
                    bytes,
                    placement,
                    accounted: false,
                }));
            }
            let waiter = self.inner.queue.waiter();
            if Self::try_reserve_device_pool(&pool, bytes, pool.capacity_bytes) {
                return Ok(BudgetAcquire::Granted(SegmentPermit {
                    inner: Arc::clone(&self.inner),
                    bytes,
                    placement,
                    accounted: false,
                }));
            }
            if let BudgetIntent::Demand(key) = intent
                && self.is_global_pioneer(key)
            {
                pool.in_use_bytes.0.fetch_add(bytes, Ordering::AcqRel);
                return Ok(BudgetAcquire::Granted(SegmentPermit {
                    inner: Arc::clone(&self.inner),
                    bytes,
                    placement,
                    accounted: false,
                }));
            }
            return Ok(BudgetAcquire::Blocked(waiter));
        }

        if matches!(intent, BudgetIntent::Prefetch) {
            let in_use = self.in_use_bytes();
            let cached = self.cached_bytes();
            if in_use.saturating_add(cached).saturating_add(bytes)
                > self.inner.prefetch_ceiling_bytes
            {
                return Ok(BudgetAcquire::Declined);
            }
            if let Ok(Some(accounted)) =
                self.try_reserve_within_cap_checked(bytes, self.inner.prefetch_ceiling_bytes)
            {
                return Ok(BudgetAcquire::Granted(SegmentPermit {
                    inner: Arc::clone(&self.inner),
                    bytes,
                    placement: MemoryPlacement::Host,
                    accounted,
                }));
            }
            return Ok(BudgetAcquire::Declined);
        }

        // Fast path: fits directly alongside current `in_use + cached`.
        let mut last_acc_err = None;
        match self.try_reserve_within_cap_checked(bytes, self.inner.capacity_bytes) {
            Ok(Some(accounted)) => {
                return Ok(BudgetAcquire::Granted(SegmentPermit {
                    inner: Arc::clone(&self.inner),
                    bytes,
                    placement: MemoryPlacement::Host,
                    accounted,
                }));
            }
            Ok(None) => {}
            Err(e) => last_acc_err = Some(e),
        }

        // Slow path 1: evict LRU cached segments if `in_use + bytes <= capacity` (or when accountant pushed back).
        let cache_held = self.inner.cache.cached_bytes();
        if cache_held > 0 {
            let needed = self
                .total_bytes()
                .saturating_add(bytes)
                .saturating_sub(self.inner.capacity_bytes)
                .max(if last_acc_err.is_some() { bytes } else { 0 });
            let reclaim_target = needed.min(cache_held);
            if reclaim_target > 0 {
                let _ = self.evict_lru_cache(reclaim_target);
            }
            match self.try_reserve_within_cap_checked(bytes, self.inner.capacity_bytes) {
                Ok(Some(accounted)) => {
                    return Ok(BudgetAcquire::Granted(SegmentPermit {
                        inner: Arc::clone(&self.inner),
                        bytes,
                        placement: MemoryPlacement::Host,
                        accounted,
                    }));
                }
                Ok(None) => {}
                Err(e) => last_acc_err = Some(e),
            }
        }

        if last_acc_err.is_some() && self.evict_aux_cache(bytes) > 0 {
            last_acc_err = None;
            match self.try_reserve_within_cap_checked(bytes, self.inner.capacity_bytes) {
                Ok(Some(accounted)) => {
                    return Ok(BudgetAcquire::Granted(SegmentPermit {
                        inner: Arc::clone(&self.inner),
                        bytes,
                        placement: MemoryPlacement::Host,
                        accounted,
                    }));
                }
                Ok(None) => {}
                Err(e) => last_acc_err = Some(e),
            }
        }

        // Slow path 2: Global Pioneer check — evict ALL cached bytes and allow soft overshoot (`R3`, `S0`),
        // while strictly honoring any external `HostMemoryAccountant` ceiling!
        let waiter = self.inner.queue.waiter();

        match self.try_reserve_within_cap_checked(bytes, self.inner.capacity_bytes) {
            Ok(Some(accounted)) => {
                return Ok(BudgetAcquire::Granted(SegmentPermit {
                    inner: Arc::clone(&self.inner),
                    bytes,
                    placement: MemoryPlacement::Host,
                    accounted,
                }));
            }
            Ok(None) => {}
            Err(e) => last_acc_err = Some(e),
        }

        if let BudgetIntent::Demand(key) = intent
            && self.is_global_pioneer(key)
        {
            let _ = self.clear_cache();
            let _ = self.evict_aux_cache(bytes);
            if self.inner.accountant.is_some() {
                match self.inner.accountant_grow(bytes) {
                    Ok(()) => {
                        self.inner.in_use_bytes.0.fetch_add(bytes, Ordering::AcqRel);
                        return Ok(BudgetAcquire::Granted(SegmentPermit {
                            inner: Arc::clone(&self.inner),
                            bytes,
                            placement: MemoryPlacement::Host,
                            accounted: true,
                        }));
                    }
                    Err(err) => {
                        if self.in_use_bytes() == 0 && self.cached_bytes() == 0 {
                            return Err(err);
                        }
                        return Ok(BudgetAcquire::Blocked(waiter));
                    }
                }
            }
            self.inner.in_use_bytes.0.fetch_add(bytes, Ordering::AcqRel);
            return Ok(BudgetAcquire::Granted(SegmentPermit {
                inner: Arc::clone(&self.inner),
                bytes,
                placement: MemoryPlacement::Host,
                accounted: false,
            }));
        }

        #[cfg(not(all(loom, feature = "loom")))]
        {
            let flushed = tls_cache::take_all(self.inner.budget_id);
            if flushed > 0 {
                self.inner.release_host_global(flushed);
            }
        }

        if let Some(err) = last_acc_err
            && self.in_use_bytes() == 0
            && self.cached_bytes() == 0
        {
            return Err(err);
        }

        Ok(BudgetAcquire::Blocked(waiter))
    }

    /// Checked variant of [`Self::force_acquire`] that evicts cached and auxiliary buffers on
    /// [`HostMemoryAccountant`] pressure and propagates hard `try_grow` rejections instead of
    /// silently creating unaccounted permits.
    pub fn try_force_acquire(&self, bytes: usize) -> VortexResult<SegmentPermit> {
        self.try_force_acquire_for(bytes, MemoryPlacement::Host)
    }

    /// Checked variant of [`Self::force_acquire_for`] on `placement`.
    pub fn try_force_acquire_for(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
    ) -> VortexResult<SegmentPermit> {
        let mut accounted = false;
        if bytes > 0 {
            match placement {
                MemoryPlacement::Host => {
                    if self.inner.accountant.is_some() {
                        if self.inner.accountant_grow(bytes).is_err() {
                            let _ = self.clear_cache();
                            let _ = self.evict_aux_cache(bytes);
                            self.inner.accountant_grow(bytes)?;
                        }
                        accounted = true;
                    }
                    self.inner.in_use_bytes.0.fetch_add(bytes, Ordering::AcqRel);
                }
                MemoryPlacement::Device(dev) => {
                    if let Some(pool) = self.inner.device_pools.read().get(&dev).cloned() {
                        pool.in_use_bytes.0.fetch_add(bytes, Ordering::AcqRel);
                    }
                }
            }
        }
        Ok(SegmentPermit {
            inner: Arc::clone(&self.inner),
            bytes,
            placement,
            accounted,
        })
    }

    /// Unconditionally reserves `bytes` as Host `in_use_bytes` (e.g., when accounting already-dispatched
    /// Pioneer or `OrderBuffer` segments).
    #[must_use]
    pub fn force_acquire(&self, bytes: usize) -> SegmentPermit {
        self.force_acquire_for(bytes, MemoryPlacement::Host)
    }

    /// Unconditionally reserves `bytes` as `in_use_bytes` on `placement` (evicting cached and
    /// auxiliary buffers first if an attached [`HostMemoryAccountant`] pushes back).
    #[must_use]
    pub fn force_acquire_for(&self, bytes: usize, placement: MemoryPlacement) -> SegmentPermit {
        let mut accounted = false;
        if bytes > 0 {
            match placement {
                MemoryPlacement::Host => {
                    if self.inner.accountant.is_some() {
                        accounted = if self.inner.accountant_grow(bytes).is_ok() {
                            true
                        } else {
                            let _ = self.clear_cache();
                            let _ = self.evict_aux_cache(bytes);
                            self.inner.accountant_grow(bytes).is_ok()
                        };
                    }
                    self.inner.in_use_bytes.0.fetch_add(bytes, Ordering::AcqRel);
                }
                MemoryPlacement::Device(dev) => {
                    if let Some(pool) = self.inner.device_pools.read().get(&dev).cloned() {
                        pool.in_use_bytes.0.fetch_add(bytes, Ordering::AcqRel);
                    }
                }
            }
        }
        SegmentPermit {
            inner: Arc::clone(&self.inner),
            bytes,
            placement,
            accounted,
        }
    }

    /// Clears all entries from the attached LRU [`SegmentCache`], shrinking [`HostMemoryAccountant`]
    /// by the exact reclaimed byte count and waking blocked waiters.
    pub fn clear_cache(&self) -> usize {
        self.evict_lru_cache(usize::MAX)
    }

    fn evict_lru_cache(&self, target_reclaim: usize) -> usize {
        let reclaimed = self.inner.cache.evict_at_least(target_reclaim);
        if reclaimed > 0 {
            self.inner.accountant_shrink(reclaimed);
            let _ = self.inner.queue.notify_all();
        }
        reclaimed
    }

    /// Inserts a segment into the detached [`SegmentCache`], enforcing Detach-on-Retain
    /// (`slice_len * 4 < parent_len`) and evicting older LRU entries if `in_use + cached > capacity`.
    pub fn cache_put(&self, key: CacheKey, buffer: BufferHandle, parent_len: usize) {
        let seg_len = buffer.len();
        if seg_len == 0 || seg_len > self.inner.capacity_bytes / 4 {
            return;
        }

        let projected = self.total_bytes().saturating_add(seg_len);
        if projected > self.inner.capacity_bytes {
            let excess = projected - self.inner.capacity_bytes;
            let _ = self.evict_lru_cache(excess);
        }

        if self.in_use_bytes().saturating_add(seg_len) > self.inner.capacity_bytes {
            return;
        }

        if self.inner.accountant.is_some() {
            if self.inner.accountant_grow(seg_len).is_err() {
                let _ = self.evict_lru_cache(seg_len);
                if self.inner.accountant_grow(seg_len).is_err() {
                    return;
                }
            }
            let (added, replaced) = self.inner.cache.insert_from_parent(key, buffer, parent_len);
            let refund = seg_len.saturating_add(replaced).saturating_sub(added);
            if refund > 0 {
                self.inner.accountant_shrink(refund);
            }
        } else {
            let _ = self.inner.cache.insert_from_parent(key, buffer, parent_len);
        }
    }

    /// Looks up a cached segment by `key` ($O(1)$ LRU promotion).
    #[must_use]
    pub fn cache_get(&self, key: &CacheKey) -> Option<BufferHandle> {
        self.inner.cache.get(key)
    }

    /// Account external `cached_bytes` retained outside `SegmentCache` (e.g., `IoScheduler` `EntryState::Held`),
    /// returning `Some(CachedPermit)` if within budget (after any LRU cache eviction) or `None` if full.
    pub fn try_reserve_cached_external(&self, bytes: usize) -> Option<CachedPermit> {
        self.try_reserve_cached_external_for(bytes, MemoryPlacement::Host)
    }

    /// Account external `cached_bytes` retained on `placement` (`Host` or `Device(DeviceId)`),
    /// returning `Some(CachedPermit)` if within budget or `None` if full.
    pub fn try_reserve_cached_external_for(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
    ) -> Option<CachedPermit> {
        if bytes == 0 {
            return Some(CachedPermit {
                inner: Arc::clone(&self.inner),
                bytes: 0,
                placement,
                accounted: false,
            });
        }

        if let MemoryPlacement::Device(dev) = placement {
            let pool_opt = self.inner.device_pools.read().get(&dev).cloned();
            let Some(pool) = pool_opt else {
                return Some(CachedPermit {
                    inner: Arc::clone(&self.inner),
                    bytes,
                    placement,
                    accounted: false,
                });
            };
            if bytes > pool.capacity_bytes / 2 {
                return None;
            }
            let mut cur_ext = pool.external_cached_bytes.0.load(Ordering::Acquire);
            loop {
                let in_use = pool.in_use_bytes.0.load(Ordering::Acquire);
                if in_use.saturating_add(cur_ext).saturating_add(bytes) > pool.capacity_bytes {
                    return None;
                }
                match pool.external_cached_bytes.0.compare_exchange_weak(
                    cur_ext,
                    cur_ext + bytes,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        return Some(CachedPermit {
                            inner: Arc::clone(&self.inner),
                            bytes,
                            placement,
                            accounted: false,
                        });
                    }
                    Err(actual) => cur_ext = actual,
                }
            }
        }

        if bytes > self.inner.capacity_bytes / 2 {
            return None;
        }

        let total = self.total_bytes().saturating_add(bytes);
        if total > self.inner.capacity_bytes {
            let _ = self.evict_lru_cache(total - self.inner.capacity_bytes);
        }

        let mut cur_ext = self.inner.external_cached_bytes.0.load(Ordering::Acquire);
        loop {
            let in_use = self.inner.in_use_bytes.0.load(Ordering::Acquire);
            let lru_cached = self.inner.cache.cached_bytes();
            if in_use
                .saturating_add(lru_cached)
                .saturating_add(cur_ext)
                .saturating_add(bytes)
                > self.inner.capacity_bytes
            {
                return None;
            }
            match self.inner.external_cached_bytes.0.compare_exchange_weak(
                cur_ext,
                cur_ext + bytes,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    let accounted = if self.inner.accountant.is_some() {
                        if self.inner.accountant_grow(bytes).is_err() {
                            let _ = self.evict_lru_cache(bytes);
                            if self.inner.accountant_grow(bytes).is_err() {
                                Self::saturating_sub_atomic(
                                    &self.inner.external_cached_bytes.0,
                                    bytes,
                                );
                                return None;
                            }
                        }
                        true
                    } else {
                        false
                    };
                    return Some(CachedPermit {
                        inner: Arc::clone(&self.inner),
                        bytes,
                        placement: MemoryPlacement::Host,
                        accounted,
                    });
                }
                Err(actual) => cur_ext = actual,
            }
        }
    }

    fn try_reserve_device_pool(pool: &DevicePool, bytes: usize, cap: usize) -> bool {
        let mut cur_in_use = pool.in_use_bytes.0.load(Ordering::Acquire);
        loop {
            let cached = pool.external_cached_bytes.0.load(Ordering::Acquire);
            if cur_in_use.saturating_add(cached).saturating_add(bytes) > cap {
                return false;
            }
            match pool.in_use_bytes.0.compare_exchange_weak(
                cur_in_use,
                cur_in_use + bytes,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => cur_in_use = actual,
            }
        }
    }

    fn saturating_sub_atomic(atom: &AtomicUsize, sub: usize) {
        let mut cur = atom.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(sub);
            match atom.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    fn take_up_to_atomic(atom: &AtomicUsize, requested: usize) -> usize {
        let mut cur = atom.load(Ordering::Acquire);
        loop {
            let taken = cur.min(requested);
            match atom.compare_exchange_weak(cur, cur - taken, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return taken,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Attempts to reserve `bytes` inside `cap` AND grow [`HostMemoryAccountant`] if configured.
    ///
    /// Returns:
    /// - `Ok(Some(accounted))` on success (`accounted == true` iff `accountant` grew by `bytes`),
    /// - `Ok(None)` when `cur_in_use + cached + bytes > cap`,
    /// - `Err(err)` when within `cap` on `SegmentBudget` but rejected by `HostMemoryAccountant::try_grow`
    ///   (rolling back `in_use_bytes` atomically before returning!).
    fn try_reserve_within_cap_checked(
        &self,
        bytes: usize,
        cap: usize,
    ) -> VortexResult<Option<bool>> {
        let mut cur_in_use = self.inner.in_use_bytes.0.load(Ordering::Acquire);
        loop {
            let cached = self.cached_bytes();
            if cur_in_use.saturating_add(cached).saturating_add(bytes) > cap {
                return Ok(None);
            }
            match self.inner.in_use_bytes.0.compare_exchange_weak(
                cur_in_use,
                cur_in_use + bytes,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    if self.inner.accountant.is_some() {
                        if let Err(err) = self.inner.accountant_grow(bytes) {
                            Self::saturating_sub_atomic(&self.inner.in_use_bytes.0, bytes);
                            let _ = self.inner.queue.notify_all();
                            return Err(err);
                        }
                        return Ok(Some(true));
                    }
                    return Ok(Some(false));
                }
                Err(actual) => cur_in_use = actual,
            }
        }
    }
}

#[cfg(not(all(loom, feature = "loom")))]
mod tls_cache {
    use std::cell::RefCell;
    use std::sync::{Arc, Weak};

    use super::SegmentBudgetInner;

    const MAX_SLOTS: usize = 8;

    struct TlsEntry {
        budget_id: u64,
        inner: Weak<SegmentBudgetInner>,
        cached_bytes: usize,
    }

    struct TlsBudgetCache {
        entries: Vec<TlsEntry>,
    }

    impl TlsBudgetCache {
        const fn new() -> Self {
            Self {
                entries: Vec::new(),
            }
        }

        fn find_mut(&mut self, budget_id: u64) -> Option<&mut TlsEntry> {
            self.entries.iter_mut().find(|e| e.budget_id == budget_id)
        }

        fn get_or_insert_slot(&mut self, inner: &Arc<SegmentBudgetInner>) -> &mut TlsEntry {
            let budget_id = inner.budget_id;
            if let Some(pos) = self.entries.iter().position(|e| e.budget_id == budget_id) {
                return &mut self.entries[pos];
            }
            if self.entries.len() < MAX_SLOTS {
                self.entries.push(TlsEntry {
                    budget_id,
                    inner: Arc::downgrade(inner),
                    cached_bytes: 0,
                });
                let last = self.entries.len() - 1;
                return &mut self.entries[last];
            }
            // Evict an empty or dead slot first, otherwise evict slot 0.
            let evict_idx = self
                .entries
                .iter()
                .position(|e| e.cached_bytes == 0 || e.inner.strong_count() == 0)
                .unwrap_or(0);
            let old = self.entries.swap_remove(evict_idx);
            if old.cached_bytes > 0
                && let Some(old_inner) = old.inner.upgrade()
            {
                old_inner.release_host_global(old.cached_bytes);
            }
            self.entries.push(TlsEntry {
                budget_id,
                inner: Arc::downgrade(inner),
                cached_bytes: 0,
            });
            let last = self.entries.len() - 1;
            &mut self.entries[last]
        }
    }

    impl Drop for TlsBudgetCache {
        fn drop(&mut self) {
            for entry in self.entries.drain(..) {
                if entry.cached_bytes > 0
                    && let Some(inner) = entry.inner.upgrade()
                {
                    inner.release_host_global(entry.cached_bytes);
                }
            }
        }
    }

    thread_local! {
        static TLS_CACHE: RefCell<TlsBudgetCache> = const { RefCell::new(TlsBudgetCache::new()) };
    }

    pub(super) fn try_reserve(budget_id: u64, bytes: usize) -> bool {
        TLS_CACHE.with(|cell| {
            let Ok(mut cache) = cell.try_borrow_mut() else {
                return false;
            };
            if let Some(entry) = cache.find_mut(budget_id)
                && entry.cached_bytes >= bytes
            {
                entry.cached_bytes -= bytes;
                return true;
            }
            false
        })
    }

    pub(super) fn take_all(budget_id: u64) -> usize {
        TLS_CACHE.with(|cell| {
            let Ok(mut cache) = cell.try_borrow_mut() else {
                return 0;
            };
            if let Some(entry) = cache.find_mut(budget_id) {
                let bytes = entry.cached_bytes;
                entry.cached_bytes = 0;
                return bytes;
            }
            0
        })
    }

    pub(super) fn stash_extra(
        inner: &Arc<SegmentBudgetInner>,
        extra: usize,
        local_cap: usize,
        local_refill: usize,
    ) {
        if extra == 0 {
            return;
        }
        let mut flush_to_global = 0usize;
        let stashed = TLS_CACHE.with(|cell| {
            let Ok(mut cache) = cell.try_borrow_mut() else {
                return false;
            };
            let entry = cache.get_or_insert_slot(inner);
            let new_cached = entry.cached_bytes.saturating_add(extra);
            if new_cached <= local_cap {
                entry.cached_bytes = new_cached;
            } else {
                entry.cached_bytes = local_refill;
                flush_to_global = new_cached - local_refill;
            }
            true
        });
        if !stashed {
            inner.release_host_global(extra);
        } else if flush_to_global > 0 {
            inner.release_host_global(flush_to_global);
        }
    }

    pub(super) fn release(
        inner: &Arc<SegmentBudgetInner>,
        bytes: usize,
        local_cap: usize,
        local_refill: usize,
    ) {
        let mut flush_to_global = 0usize;
        let handled = TLS_CACHE.with(|cell| {
            let Ok(mut cache) = cell.try_borrow_mut() else {
                return false;
            };
            let entry = cache.get_or_insert_slot(inner);
            let new_cached = entry.cached_bytes.saturating_add(bytes);
            if new_cached <= local_cap {
                entry.cached_bytes = new_cached;
            } else {
                entry.cached_bytes = local_refill;
                flush_to_global = new_cached - local_refill;
            }
            true
        });
        if !handled {
            inner.release_host_global(bytes);
        } else if flush_to_global > 0 {
            inner.release_host_global(flush_to_global);
        }
    }
}

/// RAII registration of an active worker's `(row_start, depth)` rank in [`SegmentBudget`].
///
/// When the current Global Pioneer finishes or advances its rank, dropping/updating wakes blocked
/// workers so the next lowest `(row_start, depth)` worker immediately becomes Pioneer (`S0`).
pub struct PioneerGuard {
    inner: Arc<SegmentBudgetInner>,
    key: PioneerKey,
    released: bool,
}

impl fmt::Debug for PioneerGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PioneerGuard")
            .field("key", &self.key)
            .finish()
    }
}

impl PioneerGuard {
    /// Returns the registered `PioneerKey`.
    #[must_use]
    pub const fn key(&self) -> PioneerKey {
        self.key
    }

    /// Updates this guard's `(row_start, depth)` (e.g., transitioning `NeedOffsets` `depth=0` ->
    /// `NeedElements` `depth=1`, or advancing to the next morsel), waking waiters if Pioneer rank shifted.
    pub fn update(&mut self, next_key: PioneerKey) {
        if self.key == next_key {
            return;
        }
        let pioneer_changed = {
            let mut reg = self.inner.pioneers.lock();
            let old_min = reg.active.keys().next().copied();
            if let Some(count) = reg.active.get_mut(&self.key) {
                if *count <= 1 {
                    let _ = reg.active.remove(&self.key);
                } else {
                    *count -= 1;
                }
            }
            *reg.active.entry(next_key).or_insert(0) += 1;
            self.key = next_key;
            reg.active.keys().next().copied() != old_min
        };
        if pioneer_changed {
            let _ = self.inner.queue.notify_all();
        }
    }
}

impl Drop for PioneerGuard {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let was_pioneer = {
            let mut reg = self.inner.pioneers.lock();
            let old_min = reg.active.keys().next().copied();
            if let Some(count) = reg.active.get_mut(&self.key) {
                if *count <= 1 {
                    let _ = reg.active.remove(&self.key);
                } else {
                    *count -= 1;
                }
            }
            old_min == Some(self.key)
        };
        if was_pioneer {
            let _ = self.inner.queue.notify_all();
        }
    }
}

/// RAII permit accounting `in_use_bytes` in [`SegmentBudget`] (`Host` RAM or `Device` VRAM).
pub struct SegmentPermit {
    inner: Arc<SegmentBudgetInner>,
    bytes: usize,
    placement: MemoryPlacement,
    accounted: bool,
}

impl fmt::Debug for SegmentPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentPermit")
            .field("bytes", &self.bytes)
            .field("placement", &self.placement)
            .field("accounted", &self.accounted)
            .finish()
    }
}

impl SegmentPermit {
    /// Bytes reserved by this permit.
    #[must_use]
    pub const fn bytes(&self) -> usize {
        self.bytes
    }

    /// Memory placement (`Host` or `Device(DeviceId)`) accounted by this permit.
    #[must_use]
    pub const fn placement(&self) -> MemoryPlacement {
        self.placement
    }

    /// Splits `split_bytes` off into an independent `SegmentPermit` without touching atomics.
    pub fn split(&mut self, split_bytes: usize) -> Self {
        let taken = split_bytes.min(self.bytes);
        self.bytes -= taken;
        Self {
            inner: Arc::clone(&self.inner),
            bytes: taken,
            placement: self.placement,
            accounted: self.accounted,
        }
    }

    /// Merges `other`'s bytes into `self` without waking waiters prematurely (when placements match).
    pub fn merge(&mut self, mut other: Self) {
        if Arc::ptr_eq(&self.inner, &other.inner)
            && self.placement == other.placement
            && self.accounted == other.accounted
        {
            self.bytes = self.bytes.saturating_add(other.bytes);
            other.bytes = 0;
        }
    }
}

impl Drop for SegmentPermit {
    fn drop(&mut self) {
        if self.bytes > 0 {
            match self.placement {
                MemoryPlacement::Host => {
                    SegmentBudget::saturating_sub_atomic(&self.inner.in_use_bytes.0, self.bytes);
                    if self.accounted {
                        self.inner.accountant_shrink(self.bytes);
                    }
                }
                MemoryPlacement::Device(dev) => {
                    if let Some(pool) = self.inner.device_pools.read().get(&dev).cloned() {
                        SegmentBudget::saturating_sub_atomic(&pool.in_use_bytes.0, self.bytes);
                    }
                }
            }
            let _ = self.inner.queue.notify_all();
        }
    }
}

/// RAII permit accounting externally held `cached_bytes` (e.g., `IoScheduler` `EntryState::Held`).
pub struct CachedPermit {
    inner: Arc<SegmentBudgetInner>,
    bytes: usize,
    placement: MemoryPlacement,
    accounted: bool,
}

impl fmt::Debug for CachedPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedPermit")
            .field("bytes", &self.bytes)
            .field("placement", &self.placement)
            .field("accounted", &self.accounted)
            .finish()
    }
}

impl CachedPermit {
    /// Bytes accounted as `cached_bytes`.
    #[must_use]
    pub const fn bytes(&self) -> usize {
        self.bytes
    }

    /// Memory placement (`Host` or `Device(DeviceId)`) accounted by this cached permit.
    #[must_use]
    pub const fn placement(&self) -> MemoryPlacement {
        self.placement
    }
}

impl Drop for CachedPermit {
    fn drop(&mut self) {
        if self.bytes > 0 {
            match self.placement {
                MemoryPlacement::Host => {
                    SegmentBudget::saturating_sub_atomic(
                        &self.inner.external_cached_bytes.0,
                        self.bytes,
                    );
                    if self.accounted {
                        self.inner.accountant_shrink(self.bytes);
                    }
                }
                MemoryPlacement::Device(dev) => {
                    if let Some(pool) = self.inner.device_pools.read().get(&dev).cloned() {
                        SegmentBudget::saturating_sub_atomic(
                            &pool.external_cached_bytes.0,
                            self.bytes,
                        );
                    }
                }
            }
            let _ = self.inner.queue.notify_all();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;
    use vortex_array::buffer::BufferHandle;
    use vortex_buffer::{Alignment, ByteBuffer};
    use vortex_error::{VortexResult, vortex_err};

    use crate::budget::HostMemoryAccountant;
    use crate::sync::{OrderBuffer, OrderedStep};

    use super::super::segment_cache::{CacheKey, DetachPolicy};
    use super::{BudgetAcquire, BudgetIntent, PioneerKey, SegmentBudget};

    #[test]
    fn prefetch_declines_above_75_percent_and_pioneer_evicts_and_overshoots() {
        let budget = SegmentBudget::new(2 * 1024 * 1024); // 2 MiB

        // Cache 512 KiB (4 * 128 KiB segments).
        for i in 0..4u32 {
            let buf = BufferHandle::new_host(ByteBuffer::zeroed(128 * 1024));
            budget.cache_put(
                CacheKey::segment(1, u64::from(i) * 131_072, 131_072),
                buf,
                128 * 1024,
            );
        }
        assert_eq!(budget.cached_bytes(), 512 * 1024);

        // Hold 1.1 MiB in_use -> total = 1.6 MiB > 75% of 2 MiB (1.5 MiB).
        let _p_worker0 = budget.register_pioneer(PioneerKey::new(0, 0, 0));
        let _p_worker1 = budget.register_pioneer(PioneerKey::new(1000, 0, 1));

        let permit0 =
            match budget.try_acquire(1_150_000, BudgetIntent::Demand(PioneerKey::new(0, 0, 0))) {
                BudgetAcquire::Granted(p) => p,
                other => unreachable!("expected Granted, got {other:?}"),
            };

        // Prefetch MUST decline above 75%.
        assert!(matches!(
            budget.try_acquire(64 * 1024, BudgetIntent::Prefetch),
            BudgetAcquire::Declined
        ));

        // Non-pioneer worker 1 asking for 1.5 MiB blocks cleanly without overshooting.
        let waiter1 = match budget
            .try_acquire(1_500_000, BudgetIntent::Demand(PioneerKey::new(1000, 0, 1)))
        {
            BudgetAcquire::Blocked(w) => w,
            other => unreachable!("expected Blocked, got {other:?}"),
        };
        assert!(!waiter1.has_advanced());

        // Global Pioneer (worker 0, depth=1) asking for 3 MiB evicts ALL cached_bytes and overshoots!
        let overshoot_permit = match budget.try_acquire(
            3 * 1024 * 1024,
            BudgetIntent::Demand(PioneerKey::new(0, 1, 0)),
        ) {
            BudgetAcquire::Granted(p) => p,
            other => unreachable!("expected Pioneer overshoot Granted, got {other:?}"),
        };
        assert_eq!(budget.cached_bytes(), 0);
        assert!(budget.in_use_bytes() > budget.capacity_bytes());

        drop(overshoot_permit);
        drop(permit0);
        assert!(waiter1.has_advanced());
    }

    #[test]
    fn s9_detach_on_retain_prevents_4000x_slice_pinning() {
        // S9 Gate: 16 MiB coalesced buffer sliced into 4 KiB retained segments (4,096x amplification).
        let parent_len = 16 * 1024 * 1024;
        let slice_len = 4 * 1024;
        assert!(DetachPolicy::should_detach(slice_len, parent_len));

        let coalesced = ByteBuffer::full(0xAB, parent_len);
        let coalesced_ptr_range =
            coalesced.as_ptr().addr()..(coalesced.as_ptr().addr() + parent_len);

        let detached = DetachPolicy::slice_host(
            &coalesced,
            4096..(4096 + slice_len),
            Alignment::new(64),
            true,
        );
        drop(coalesced);

        // Detached slice MUST point outside the freed 16 MiB parent range and maintain 64B alignment!
        assert!(!coalesced_ptr_range.contains(&detached.as_ptr().addr()));
        assert_eq!(detached.len(), slice_len);
        assert!(detached.is_aligned(Alignment::new(64)));
        assert!(detached.as_slice().iter().all(|&b| b == 0xAB));
    }

    #[test]
    fn s0_tight_2mib_budget_16_workers_row_ordered_chaos() {
        // S0 Gate: Tight 2 MiB SegmentBudget, 16 OS threads executing out-of-order morsels (including
        // oversized 1.5 MiB Pioneer morsels and 0-row pruned morsels) into RowOrdered OrderBuffer.
        const TOTAL_MORSELS: u64 = 128;
        const ROWS_PER_MORSEL: u64 = 100;
        const WORKERS: usize = 16;

        let budget = SegmentBudget::new(2 * 1024 * 1024);
        let order_buf: OrderBuffer<u64> = OrderBuffer::new(TOTAL_MORSELS * ROWS_PER_MORSEL, None);
        let next_morsel = Arc::new(AtomicUsize::new(0));

        thread::scope(|s| {
            for worker_id in 0..WORKERS {
                let b = budget.clone();
                let ob = order_buf.clone();
                let claim = Arc::clone(&next_morsel);
                s.spawn(move || {
                    loop {
                        let m = claim.fetch_add(1, Ordering::Relaxed);
                        if m as u64 >= TOTAL_MORSELS {
                            break;
                        }
                        let row_start = (m as u64) * ROWS_PER_MORSEL;
                        let range = row_start..(row_start + ROWS_PER_MORSEL);
                        let guard = ob.guard(range);

                        // Every 5th morsel is 0-I/O pruned (drops SpanGuard directly -> Empty(range)).
                        if m % 5 == 0 {
                            drop(guard);
                            continue;
                        }

                        let key = PioneerKey::new(row_start, 0, worker_id as u32);
                        let _pioneer_reg = b.register_pioneer(key);
                        let req_bytes = if m % 17 == 0 {
                            1_600_000 // > 75% of 2 MiB budget — forces Pioneer coordination!
                        } else {
                            384 * 1024
                        };

                        // Spin-step via epoch-checked Waiter until granted.
                        let permit = loop {
                            match b.try_acquire(req_bytes, BudgetIntent::Demand(key)) {
                                BudgetAcquire::Granted(p) => break p,
                                BudgetAcquire::Blocked(waiter) => {
                                    if !waiter.has_advanced() {
                                        thread::yield_now();
                                    }
                                }
                                BudgetAcquire::Declined => unreachable!(),
                            }
                        };

                        // Exercise ListReadState-style depth escalation on Pioneer (depth=1).
                        let elem_key = PioneerKey::new(row_start, 1, worker_id as u32);
                        let elem_permit = loop {
                            match b.try_acquire(64 * 1024, BudgetIntent::Demand(elem_key)) {
                                BudgetAcquire::Granted(p) => break p,
                                BudgetAcquire::Blocked(waiter) => {
                                    if !waiter.has_advanced() {
                                        thread::yield_now();
                                    }
                                }
                                BudgetAcquire::Declined => unreachable!(),
                            }
                        };
                        drop(permit); // Drop offsets permit before completing elements (`S4`)!

                        // Populate detached cache opportunistically.
                        let cached_slice = BufferHandle::new_host(ByteBuffer::full(1, 4 * 1024));
                        b.cache_put(
                            CacheKey::segment(1, row_start, 4096),
                            cached_slice,
                            16 * 1024 * 1024,
                        );

                        guard.emit_batch(ROWS_PER_MORSEL, row_start, 0);
                        drop(elem_permit);
                    }
                });
            }

            // Consumer drains RowOrdered batches concurrently, verifying exact monotonic row order & 0 gaps!
            let mut expected_morsels = Vec::new();
            for m in 0..TOTAL_MORSELS {
                if m % 5 != 0 {
                    expected_morsels.push(m * ROWS_PER_MORSEL);
                }
            }

            let mut actual = Vec::with_capacity(expected_morsels.len());
            loop {
                match order_buf.pop_next() {
                    OrderedStep::Batch {
                        range,
                        emitted_rows,
                        payload,
                        ..
                    } => {
                        assert_eq!(range.start, payload);
                        assert_eq!(emitted_rows, ROWS_PER_MORSEL);
                        actual.push(payload);
                    }
                    OrderedStep::Blocked(_) => thread::yield_now(),
                    OrderedStep::Done => break,
                }
            }

            assert_eq!(actual, expected_morsels);
        });

        assert_eq!(budget.in_use_bytes(), 0);
        assert!(budget.cached_bytes() <= budget.capacity_bytes());
    }

    #[test]
    fn bounded_budget_defaults_host_io_reservation_and_surfaces_accountant_rejection() {
        #[derive(Debug)]
        struct CappedAccountant {
            cap: usize,
            used: AtomicUsize,
        }

        impl HostMemoryAccountant for CappedAccountant {
            fn try_grow(&self, bytes: usize) -> VortexResult<()> {
                let mut cur = self.used.load(Ordering::Acquire);
                loop {
                    if cur.saturating_add(bytes) > self.cap {
                        return Err(vortex_err!(
                            "CappedAccountant limit {} exceeded by {}",
                            self.cap,
                            bytes
                        ));
                    }
                    match self.used.compare_exchange_weak(
                        cur,
                        cur + bytes,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => return Ok(()),
                        Err(actual) => cur = actual,
                    }
                }
            }

            fn shrink(&self, bytes: usize) {
                let mut cur = self.used.load(Ordering::Acquire);
                loop {
                    let next = cur.saturating_sub(bytes);
                    match self.used.compare_exchange_weak(
                        cur,
                        next,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => break,
                        Err(actual) => cur = actual,
                    }
                }
            }
        }

        // P0-2: Bounded SegmentBudget defaults `reserves_host_io() == true`; `usize::MAX` stays false.
        assert!(SegmentBudget::new(4 * 1024 * 1024).reserves_host_io());
        assert!(!SegmentBudget::new(usize::MAX).reserves_host_io());

        let acc = Arc::new(CappedAccountant {
            cap: 256 * 1024,
            used: AtomicUsize::new(0),
        });
        let budget = SegmentBudget::new(1024 * 1024).with_accountant(Arc::clone(&acc) as _);

        // Populate 128 KiB in SegmentCache; a 192 KiB `try_force_acquire` evicts cache and succeeds!
        budget.cache_put(
            CacheKey::segment(1, 0, 128 * 1024),
            BufferHandle::new_host(ByteBuffer::zeroed(128 * 1024)),
            128 * 1024,
        );
        assert_eq!(budget.cached_bytes(), 128 * 1024);

        let permit = budget
            .try_force_acquire(192 * 1024)
            .expect("evicting cache must allow 192 KiB inside 256 KiB accountant");
        assert_eq!(budget.cached_bytes(), 0);
        assert_eq!(acc.used.load(Ordering::Acquire), 192 * 1024);
        drop(permit);
        assert_eq!(budget.in_use_bytes(), 0);
        assert_eq!(acc.used.load(Ordering::Acquire), 0);

        // Requesting 512 KiB (<= 1 MiB budget, > 256 KiB accountant) with 0 active/cached bytes MUST surface Err!
        assert!(budget.try_reserve_host_checked(512 * 1024, false).is_err());
        assert!(budget.try_force_acquire(512 * 1024).is_err());
        assert_eq!(budget.in_use_bytes(), 0);
        assert_eq!(acc.used.load(Ordering::Acquire), 0);
    }
}
