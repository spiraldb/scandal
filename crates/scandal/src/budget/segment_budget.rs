//! Relaxed segment-only `SegmentBudget` with Global Pioneer overshoot & 75% Prefetch gate (`R3`, `R4`, `S0`, `S9`).

use std::cmp::Ordering as CmpOrdering;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::{Mutex, RwLock};
use rustc_hash::FxHashMap;
use vortex_error::{VortexError, VortexResult, vortex_err};

use crate::io::{DeviceId, MemoryPlacement};
use crate::sync::{WaitQueue, Waiter};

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

#[inline]
const fn accountant_quantum_for(capacity_bytes: usize) -> usize {
    if capacity_bytes >= MIN_QUANTUM_CAPACITY && capacity_bytes < usize::MAX {
        ACCOUNTANT_QUANTUM
    } else {
        1
    }
}

/// Host callbacks and changes to the unused portion of their grants must
/// agree on one balance. A concurrent reservation cannot spend spare bytes
/// while another thread is returning them to the host.
#[derive(Default)]
struct HostBalance {
    raw: usize,
    reported: usize,
}

struct Denied {
    error: VortexError,
    outstanding: bool,
}

impl Denied {
    // Classify pressure at the time of rejection. The last grant may already
    // have been returned by the time the driver decides whether to park.
    fn backpressure(self) -> VortexResult<bool> {
        if self.outstanding {
            Ok(false)
        } else {
            Err(self.error)
        }
    }
}

struct SegmentBudgetInner {
    capacity_bytes: usize,
    prefetch_ceiling_bytes: usize,
    in_use_bytes: PaddedAtomicUsize,
    external_cached_bytes: PaddedAtomicUsize,
    balance: Mutex<HostBalance>,
    accountant_quantum: usize,
    accountant: Option<Arc<dyn HostMemoryAccountant>>,
    aux_evictor: RwLock<Option<AuxCacheEvictor>>,
    reserve_host_io: bool,
    device_pools: RwLock<FxHashMap<DeviceId, Arc<DevicePool>>>,
    pioneers: Mutex<PioneerRegistry>,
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

    fn rounded_charge(&self, bytes: usize) -> usize {
        let quantum = self.accountant_quantum;
        bytes
            .checked_add(quantum - 1)
            .map_or(bytes, |v| (v / quantum) * quantum)
    }

    fn accountant_grow(&self, bytes: usize) -> Result<(), Denied> {
        self.try_charge(bytes, usize::MAX).map(|_| ())
    }

    // Count the new grant against both capacity and the host's hard limit
    // before publishing either the cached or in-use counter. No tentative
    // reservation has to be undone or cause a wakeup on rejection.
    fn try_charge(&self, bytes: usize, cap: usize) -> Result<bool, Denied> {
        let Some(acc) = &self.accountant else {
            return Ok(true);
        };
        let mut balance = self.balance.lock();
        let denied = |error| Denied {
            error,
            outstanding: balance.raw != 0,
        };
        let next = balance
            .raw
            .checked_add(bytes)
            .ok_or_else(|| denied(vortex_err!("host reservation overflow")))?;
        if next > cap {
            return Ok(false);
        }
        if next > balance.reported {
            let target = self.rounded_charge(next);
            let grant = match acc.try_grow(target - balance.reported) {
                Ok(()) => target,
                Err(_) if target > next => {
                    acc.try_grow(next - balance.reported).map_err(denied)?;
                    next
                }
                Err(error) => return Err(denied(error)),
            };
            balance.reported = grant;
        }
        balance.raw = next;
        Ok(true)
    }

    fn accountant_shrink(&self, bytes: usize) {
        let Some(acc) = &self.accountant else {
            return;
        };
        let mut balance = self.balance.lock();
        balance.raw = balance.raw.saturating_sub(bytes);
        let target = self.rounded_charge(balance.raw);
        if target < balance.reported {
            acc.shrink(balance.reported - target);
            balance.reported = target;
        }
    }
}

impl Drop for SegmentBudgetInner {
    fn drop(&mut self) {
        if let Some(acc) = &self.accountant {
            let rem = self.balance.get_mut().reported;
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
        Self {
            inner: Arc::new(SegmentBudgetInner {
                capacity_bytes,
                prefetch_ceiling_bytes,
                in_use_bytes: PaddedAtomicUsize::new(0),
                external_cached_bytes: PaddedAtomicUsize::new(0),
                balance: Mutex::default(),
                accountant_quantum: accountant_quantum_for(capacity_bytes),
                accountant: None,
                aux_evictor: RwLock::new(None),
                reserve_host_io: capacity_bytes < usize::MAX,
                device_pools: RwLock::new(FxHashMap::default()),
                pioneers: Mutex::new(PioneerRegistry {
                    active: BTreeMap::new(),
                }),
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
        let device_pools = self.inner.device_pools.read().clone();
        Self {
            inner: Arc::new(SegmentBudgetInner {
                capacity_bytes: self.inner.capacity_bytes,
                prefetch_ceiling_bytes: self.inner.prefetch_ceiling_bytes,
                in_use_bytes: PaddedAtomicUsize::new(0),
                external_cached_bytes: PaddedAtomicUsize::new(0),
                balance: Mutex::default(),
                accountant_quantum: self.inner.accountant_quantum,
                accountant: Some(accountant),
                aux_evictor: RwLock::new(self.inner.aux_evictor.read().clone()),
                reserve_host_io: true,
                device_pools: RwLock::new(device_pools),
                pioneers: Mutex::new(PioneerRegistry {
                    active: BTreeMap::new(),
                }),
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
    pub fn set_aux_evictor(&self, evictor: AuxCacheEvictor) {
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
        let device_pools = self.inner.device_pools.read().clone();
        Self {
            inner: Arc::new(SegmentBudgetInner {
                capacity_bytes: self.inner.capacity_bytes,
                prefetch_ceiling_bytes: self.inner.prefetch_ceiling_bytes,
                in_use_bytes: PaddedAtomicUsize::new(0),
                external_cached_bytes: PaddedAtomicUsize::new(0),
                balance: Mutex::default(),
                accountant_quantum: self.inner.accountant_quantum,
                accountant: self.inner.accountant.clone(),
                aux_evictor: RwLock::new(self.inner.aux_evictor.read().clone()),
                reserve_host_io: enabled || self.inner.accountant.is_some(),
                device_pools: RwLock::new(device_pools),
                pioneers: Mutex::new(PioneerRegistry {
                    active: BTreeMap::new(),
                }),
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
        self.inner.external_cached_bytes.0.load(Ordering::Acquire)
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

        self.reserve_demand(bytes, || allow_soft_overshoot)
    }

    fn reserve_demand(
        &self,
        bytes: usize,
        can_overshoot: impl FnOnce() -> bool,
    ) -> VortexResult<bool> {
        let reserve = || self.try_reserve_within_cap_checked(bytes, self.inner.capacity_bytes);
        let mut attempt = reserve();
        if attempt.is_err() && self.evict_aux_cache(bytes) > 0 {
            attempt = reserve();
        }
        match attempt {
            Ok(Some(_)) => return Ok(true),
            _ if can_overshoot() => {}
            Ok(None) => return Ok(false),
            Err(denied) => return denied.backpressure(),
        }
        let _ = self.clear_cache();
        let _ = self.evict_aux_cache(bytes);
        if let Err(denied) = self.inner.accountant_grow(bytes) {
            return denied.backpressure();
        }
        self.inner.in_use_bytes.0.fetch_add(bytes, Ordering::AcqRel);
        Ok(true)
    }

    /// Releases `bytes` previously reserved via [`Self::try_reserve_for`] / [`Self::try_reserve_host_checked`]
    /// on `placement`, waking any blocked [`Waiter`]s and shrinking [`HostMemoryAccountant`].
    pub fn release_for(&self, bytes: usize, placement: MemoryPlacement) {
        if bytes == 0 {
            return;
        }
        match placement {
            // A different executor thread may need the entire budget next.
            // Never retain unused credit in the completing thread.
            MemoryPlacement::Host => self.inner.release_host_global(bytes),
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
                    self.inner
                        .accountant_grow(bytes)
                        .map_err(|denied| denied.error)?;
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

        // Subscribe before testing capacity, including when a competing host
        // grant can be released between rejection and parking.
        let waiter = self.inner.queue.waiter();
        if self.reserve_demand(
            bytes,
            || matches!(intent, BudgetIntent::Demand(key) if self.is_global_pioneer(key)),
        )? {
            Ok(BudgetAcquire::Granted(SegmentPermit {
                inner: Arc::clone(&self.inner),
                bytes,
                placement,
                accounted: self.inner.accountant.is_some(),
            }))
        } else {
            Ok(BudgetAcquire::Blocked(waiter))
        }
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
                            self.inner
                                .accountant_grow(bytes)
                                .map_err(|denied| denied.error)?;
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

    /// Clears all entries from the attached cache (no-op now that `SegmentCache` is removed).
    pub fn clear_cache(&self) -> usize {
        0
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

        let reserve = || {
            self.reserve_host_bytes(
                bytes,
                self.inner.capacity_bytes,
                &self.inner.external_cached_bytes.0,
                &self.inner.in_use_bytes.0,
            )
        };
        let accounted = match reserve() {
            Ok(grant) => grant?,
            Err(_) if self.evict_aux_cache(bytes) > 0 => reserve().ok()??,
            Err(_) => return None,
        };
        Some(CachedPermit {
            inner: Arc::clone(&self.inner),
            bytes,
            placement,
            accounted,
        })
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

    fn try_reserve_within_cap_checked(
        &self,
        bytes: usize,
        cap: usize,
    ) -> Result<Option<bool>, Denied> {
        self.reserve_host_bytes(
            bytes,
            cap,
            &self.inner.in_use_bytes.0,
            &self.inner.external_cached_bytes.0,
        )
    }

    // Cached and in-use credits share one external balance. Without an
    // accountant the relaxed segment budget needs only the local counter CAS.
    fn reserve_host_bytes(
        &self,
        bytes: usize,
        cap: usize,
        counter: &AtomicUsize,
        other: &AtomicUsize,
    ) -> Result<Option<bool>, Denied> {
        if self.inner.accountant.is_some() {
            if !self.inner.try_charge(bytes, cap)? {
                return Ok(None);
            }
            counter.fetch_add(bytes, Ordering::AcqRel);
            return Ok(Some(true));
        }
        let mut current = counter.load(Ordering::Acquire);
        loop {
            let Some(next) = current.checked_add(bytes) else {
                return Ok(None);
            };
            if next > cap || other.load(Ordering::Acquire) > cap - next {
                return Ok(None);
            }
            match counter.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return Ok(Some(false)),
                Err(actual) => current = actual,
            }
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
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier};
    use std::thread;

    use vortex_buffer::{Alignment, ByteBuffer};
    use vortex_error::{VortexResult, vortex_err};

    use crate::budget::HostMemoryAccountant;
    use crate::sync::{OrderBuffer, OrderedStep};

    use super::super::segment_cache::DetachPolicy;
    use super::{BudgetAcquire, BudgetIntent, PioneerKey, SegmentBudget};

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

    #[test]
    fn cached_and_active_reservations_cannot_spend_the_same_host_grant() {
        const MIB: usize = 1024 * 1024;
        let acc = Arc::new(CappedAccountant {
            cap: 8 * MIB,
            used: AtomicUsize::new(0),
        });
        let budget = SegmentBudget::new(32 * MIB).with_accountant(Arc::clone(&acc) as _);
        for _ in 0..32 {
            // First reservation has 3 MiB of unused credit. A larger grant
            // and a cache insertion race for those same 3 MiB.
            let first = budget.try_force_acquire(MIB).expect("initial reservation");
            let gate = Barrier::new(2);
            let (active, cached) = thread::scope(|scope| {
                let grant = scope.spawn(|| {
                    gate.wait();
                    budget
                        .try_reserve_host_checked(7 * MIB, false)
                        .expect("pressure is transient")
                });
                gate.wait();
                let cached = budget.try_reserve_cached_external(3 * MIB);
                (grant.join().expect("worker"), cached)
            });
            assert_ne!(active, cached.is_some());
            assert!(budget.total_bytes() <= acc.used.load(Ordering::Acquire));
            if active {
                budget.release_for(7 * MIB, crate::io::MemoryPlacement::Host);
            }
            drop((first, cached));
            assert_eq!(acc.used.load(Ordering::Acquire), 0);
        }
    }

    #[test]
    fn bounded_budget_defaults_host_io_reservation_and_surfaces_accountant_rejection() {
        // P0-2: Bounded SegmentBudget defaults `reserves_host_io() == true`; `usize::MAX` stays false.
        assert!(SegmentBudget::new(4 * 1024 * 1024).reserves_host_io());
        assert!(!SegmentBudget::new(usize::MAX).reserves_host_io());

        let acc = Arc::new(CappedAccountant {
            cap: 256 * 1024,
            used: AtomicUsize::new(0),
        });
        let budget = SegmentBudget::new(1024 * 1024).with_accountant(Arc::clone(&acc) as _);

        let permit = budget
            .try_force_acquire(192 * 1024)
            .expect("192 KiB inside 256 KiB accountant must succeed");
        assert_eq!(budget.cached_bytes(), 0);
        assert_eq!(acc.used.load(Ordering::Acquire), 192 * 1024);
        // A blocked driver must sleep until a real grant is returned.
        let waiter = budget.waiter();
        assert!(matches!(
            budget.try_reserve_host_checked(128 * 1024, false),
            Ok(false)
        ));
        assert!(!waiter.has_advanced());
        drop(permit);
        assert!(waiter.has_advanced());
        assert_eq!(budget.in_use_bytes(), 0);
        assert_eq!(acc.used.load(Ordering::Acquire), 0);

        // Requesting 512 KiB (<= 1 MiB budget, > 256 KiB accountant) with 0 active/cached bytes MUST surface Err!
        assert!(budget.try_reserve_host_checked(512 * 1024, false).is_err());
        assert!(budget.try_force_acquire(512 * 1024).is_err());
        assert_eq!(budget.in_use_bytes(), 0);
        assert_eq!(acc.used.load(Ordering::Acquire), 0);
    }
}
