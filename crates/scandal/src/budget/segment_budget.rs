//! Relaxed segment-only `SegmentBudget` with Global Pioneer overshoot & 75% Prefetch gate (`R3`, `R4`, `S0`, `S9`).

use crate::sync::Callbacks;
use std::cmp::Ordering as CmpOrdering;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Wake;

use parking_lot::{Mutex, RwLock};
use rustc_hash::FxHashMap;
use vortex_error::{VortexError, VortexResult, vortex_err};

use crate::io::read_batch::unclaimed::Unclaimed;
use crate::io::{DeviceId, MemoryPlacement};
use crate::sync::{WaitQueue, Waiter};

mod backing;
mod pool;

use backing::HostPool;
pub(crate) use backing::{Publication, guard_host};

use pool::{Claim, Pool};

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

struct PioneerRegistry {
    /// Count of active registrations per `PioneerKey` (min key = current Global Pioneer).
    active: BTreeMap<PioneerKey, u32>,
}

type AuxCacheEvictor = Arc<dyn Fn(usize) -> usize + Send + Sync>;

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

/// First use creates an uncapped pool. Registering a limit updates the same
/// pool so even raw reservations always release into the pool they charged.
struct DevicePool {
    pool: Pool,
    configured: bool,
}

impl Default for DevicePool {
    fn default() -> Self {
        Self {
            pool: Pool::new(usize::MAX),
            configured: false,
        }
    }
}

struct SegmentBudgetInner {
    unclaimed: Arc<Unclaimed>,
    host: Arc<HostPool>,
    aux_evictor: RwLock<Option<AuxCacheEvictor>>,
    device_pools: Arc<RwLock<FxHashMap<DeviceId, DevicePool>>>,
    pioneers: Mutex<PioneerRegistry>,
    queue: WaitQueue,
}

impl SegmentBudgetInner {
    fn release(&self, bytes: usize, placement: MemoryPlacement, cached: bool) {
        if bytes == 0 {
            return;
        }
        let _callbacks = Callbacks::enter();
        match placement {
            MemoryPlacement::Host => self.host.release(bytes, cached),
            MemoryPlacement::Device(dev) => {
                if let Some(device) = self.device_pools.read().get(&dev) {
                    device.pool.release(bytes, cached, None);
                }
            }
        }
        let _ = self.queue.notify_all();
    }
}

/// Relaxed segment-only memory budget (`DESIGN.md` §0.7, §4.2, `R3`, `R4`, `S0`, `S9`).
///
/// Active transfers and cached segments spend one total per placement.
/// Prefetch stops at 75% utilization. Demand can exhaust capacity, and the
/// global pioneer can exceed it to make progress. Every host claim must
/// still fit the external [`HostMemoryAccountant`] hard ceiling.
#[derive(Clone)]
pub struct SegmentBudget {
    reserve_host_io: bool,
    inner: Arc<SegmentBudgetInner>,
}

impl fmt::Debug for SegmentBudget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentBudget")
            .field("capacity_bytes", &self.capacity_bytes())
            .field("in_use_bytes", &self.in_use_bytes())
            .field("cached_bytes", &self.cached_bytes())
            .field("has_accountant", &self.inner.host.accountant.is_some())
            .finish()
    }
}

/// A consumer can release input without waiting for more storage. This
/// obligation carries no byte charge and ends at the next suspension.
pub(crate) struct ConsumerTurn(Arc<SegmentBudgetInner>);

impl Drop for ConsumerTurn {
    fn drop(&mut self) {
        if self.0.host.pool.end_turn() {
            let _ = self.0.queue.notify_all();
        }
    }
}

/// The first notification consumes this wait. A wake does not promise
/// that the host will poll again (e.g. a dropped stream next() future).
pub(crate) struct InputWait {
    pub(crate) round: u64,
    wake: Arc<WaitQueue>,
    epoch: u64,
    refunds: WaitQueue,
    protected: AtomicBool,
}

impl InputWait {
    pub(crate) fn waiter(&self) -> Waiter {
        self.wake.waiter_at(self.epoch)
    }

    pub(crate) fn pending(&self) -> bool {
        self.wake.epoch() == self.epoch
    }

    pub(crate) fn invalidate(&self) {
        let _callbacks = Callbacks::enter();
        self.wake.notify_all();
        self.release_progress();
    }

    // Publish interest first. Even if the worker never resumes, either
    // we see the advanced epoch or the wake releases this protection.
    pub(crate) fn protect_progress(&self) -> bool {
        self.protected.store(true, Ordering::SeqCst);
        self.pending()
    }

    pub(crate) fn release_progress(&self) {
        if self.protected.swap(false, Ordering::SeqCst) {
            let _ = self.refunds.notify_all();
        }
    }
}

impl Wake for InputWait {
    fn wake(self: Arc<Self>) {
        self.invalidate();
    }
}

impl SegmentBudget {
    pub(crate) fn host_can_release(&self) -> bool {
        self.inner.host.pool.can_still_release()
    }

    pub(crate) fn unclaimed(&self) -> &Arc<Unclaimed> {
        &self.inner.unclaimed
    }

    fn start_turn(&self) -> ConsumerTurn {
        self.inner.host.pool.begin_turn();
        ConsumerTurn(Arc::clone(&self.inner))
    }

    pub(crate) fn consumer_turn(&self) -> Option<ConsumerTurn> {
        self.accountant().map(|_| self.start_turn())
    }

    pub(crate) fn input_wait(&self, wake: &Arc<WaitQueue>) -> Arc<InputWait> {
        debug_assert!(self.accountant().is_some());
        Arc::new(InputWait {
            round: self.unclaimed().round(),
            wake: Arc::clone(wake),
            epoch: wake.epoch(),
            refunds: self.inner.queue.clone(),
            protected: AtomicBool::new(false),
        })
    }
}

/// What can be spent to start this physical transfer.
#[derive(Clone, Copy)]
pub(crate) enum Transfer {
    Prefetch,
    Coalesced,
    Required,
    Progress,
}

impl SegmentBudget {
    /// Creates a `SegmentBudget` capped at `capacity_bytes` (with single-cached-item cap `capacity_bytes / 2`).
    #[must_use]
    pub fn new(capacity_bytes: usize) -> Self {
        Self {
            reserve_host_io: capacity_bytes < usize::MAX,
            inner: Arc::new(SegmentBudgetInner {
                unclaimed: Arc::default(),
                host: HostPool::new(capacity_bytes, None),
                aux_evictor: RwLock::new(None),
                device_pools: Arc::default(),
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
    pub fn with_accountant(self, accountant: Arc<dyn HostMemoryAccountant>) -> Self {
        if self
            .accountant()
            .is_some_and(|current| Arc::ptr_eq(current, &accountant))
        {
            return self;
        }
        Self {
            reserve_host_io: true,
            inner: Arc::new(SegmentBudgetInner {
                unclaimed: Arc::default(),
                host: HostPool::new(self.capacity_bytes(), Some(accountant)),
                aux_evictor: RwLock::new(self.inner.aux_evictor.read().clone()),
                device_pools: Arc::clone(&self.inner.device_pools),
                pioneers: Mutex::new(PioneerRegistry {
                    active: BTreeMap::new(),
                }),
                queue: self.inner.queue.clone(),
            }),
        }
    }

    /// Returns the attached [`HostMemoryAccountant`], if any.
    #[must_use]
    pub fn accountant(&self) -> Option<&Arc<dyn HostMemoryAccountant>> {
        self.inner.host.accountant.as_ref()
    }

    /// Registers an auxiliary cache eviction callback (e.g. `ScandalRuntime`'s `S3FifoCache`)
    /// invoked when the external [`HostMemoryAccountant`] pushes back on a Host reservation.
    pub fn set_aux_evictor(&self, evictor: AuxCacheEvictor) {
        *self.inner.aux_evictor.write() = Some(evictor);
    }

    fn evict_aux_cache(&self, target_bytes: usize) -> usize {
        let evictor_opt = self.inner.aux_evictor.read().clone();
        match evictor_opt {
            Some(evict) => Callbacks::invoke(|| evict(target_bytes)).unwrap_or(0),
            None => 0,
        }
    }

    /// Enables or disables Reserve-Before-Dispatch for `MemoryPlacement::Host` physical reads in
    /// `IoScheduler` (enabled automatically by [`Self::with_accountant`] and `ScandalRuntime`).
    #[must_use]
    pub fn with_host_io_reservation(mut self, enabled: bool) -> Self {
        // Binding policy belongs to this handle. Outstanding claims, pioneer
        // registrations and wakeups still belong to the original pool.
        self.reserve_host_io = enabled || self.accountant().is_some();
        self
    }

    /// Returns `true` when `IoScheduler` should reserve `MemoryPlacement::Host` physical reads
    /// against this budget before dispatch.
    #[inline]
    #[must_use]
    pub fn reserves_host_io(&self) -> bool {
        self.reserve_host_io
    }

    /// Necessary size condition for retaining one speculative host segment.
    /// Admission still checks current charges and the host accountant.
    pub(crate) fn can_cache_segment(&self, bytes: usize) -> bool {
        self.inner.host.pool.can_cache_segment(bytes)
    }

    /// Configured soft/hard capacity in bytes.
    #[must_use]
    pub fn capacity_bytes(&self) -> usize {
        self.inner.host.pool.capacity()
    }

    /// Bytes currently held by active [`SegmentPermit`]s (`in_use_bytes`).
    #[inline]
    #[must_use]
    pub fn in_use_bytes(&self) -> usize {
        self.inner.host.pool.active()
    }

    /// Live backing bytes after publication, including cached segments.
    /// An exported alias keeps its entire allocation charged after eviction.
    #[must_use]
    pub fn resident_bytes(&self) -> usize {
        self.inner.host.pool.cached()
    }

    /// Historical name for the resident subset of total bytes.
    #[inline]
    #[must_use]
    pub fn cached_bytes(&self) -> usize {
        self.resident_bytes()
    }

    /// Bytes currently retained via external [`CachedPermit`]s (e.g. `IoScheduler` `EntryState::Held`).
    #[inline]
    #[must_use]
    pub fn external_cached_bytes(&self) -> usize {
        self.resident_bytes()
    }

    /// Read-only fast check for whether a speculative `Prefetch` of `bytes` fits below the 75% ceiling
    /// (never mutates atomics or fires wakeup queues!).
    #[inline]
    #[must_use]
    pub fn allows_prefetch(&self, bytes: usize) -> bool {
        self.total_bytes().saturating_add(bytes) <= self.inner.host.pool.prefetch_ceiling()
    }

    /// Lock-free remaining byte headroom below the 75% Host prefetch ceiling (`R3`).
    #[inline]
    #[must_use]
    pub fn prefetch_headroom_bytes(&self) -> usize {
        self.inner
            .host
            .pool
            .prefetch_ceiling()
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
                    Some(device) if device.configured => {
                        device.pool.total().saturating_add(bytes) <= device.pool.prefetch_ceiling()
                    }
                    _ => true,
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

    /// Set a VRAM ceiling while preserving all claims, including any
    /// acquired before the first limit was configured.
    pub fn set_device_limit(&self, device_id: DeviceId, max_bytes: usize) {
        {
            let mut pools = self.inner.device_pools.write();
            let device = pools.entry(device_id).or_default();
            device.pool.set_capacity(max_bytes);
            device.configured = true;
        }
        let _ = self.inner.queue.notify_all();
    }

    /// Configured byte ceiling for `device_id`, if registered via [`Self::with_device_limit`].
    #[must_use]
    pub fn device_capacity_bytes(&self, device_id: DeviceId) -> Option<usize> {
        self.inner
            .device_pools
            .read()
            .get(&device_id)
            .filter(|device| device.configured)
            .map(|device| device.pool.capacity())
    }

    /// Device VRAM bytes currently in use (`in_use_bytes`) on `device_id`.
    #[must_use]
    pub fn device_in_use_bytes(&self, device_id: DeviceId) -> usize {
        self.inner
            .device_pools
            .read()
            .get(&device_id)
            .map_or(0, |device| device.pool.active())
    }

    /// Device VRAM bytes currently retained as external `Held` slices on `device_id`.
    #[must_use]
    pub fn device_cached_bytes(&self, device_id: DeviceId) -> usize {
        self.inner
            .device_pools
            .read()
            .get(&device_id)
            .map_or(0, |device| device.pool.cached())
    }

    /// Attempts a raw non-RAII byte reservation on `placement` (`Host` or `Device(DeviceId)`),
    /// returning `true` if `bytes` fit within the configured ceiling (and external [`HostMemoryAccountant`]).
    ///
    /// Pair with [`Self::release_for`] (or prefer RAII [`Self::try_acquire_for`]!).
    #[cfg(test)]
    fn try_reserve_for(&self, bytes: usize, placement: MemoryPlacement) -> bool {
        matches!(
            self.try_reserve_for_dispatch(bytes, placement, false),
            Ok(true)
        )
    }

    /// Attempt a Host claim, distinguishing temporary backpressure from a
    /// rejection with no live grant to release.
    #[cfg(test)]
    fn try_reserve_host_checked(
        &self,
        bytes: usize,
        allow_soft_overshoot: bool,
    ) -> VortexResult<bool> {
        self.reserve_demand(bytes, MemoryPlacement::Host, || {
            allow_soft_overshoot.then_some(Claim::Pioneer)
        })
    }

    /// Only the permit can refund a successful reservation. Its pool cannot
    /// change when a builder attaches a new accountant to another handle.
    pub(crate) fn acquire_transfer(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
        transfer: Transfer,
    ) -> VortexResult<Option<SegmentPermit>> {
        let _callbacks = self.accountant().map(|_| Callbacks::enter());
        let acquired = match transfer {
            Transfer::Prefetch => self.try_reserve_prefetch(bytes, placement),
            Transfer::Coalesced => self.try_reserve_optional_for_dispatch(bytes, placement)?,
            Transfer::Required | Transfer::Progress => self.try_reserve_for_dispatch(
                bytes,
                placement,
                matches!(transfer, Transfer::Progress),
            )?,
        };
        Ok(acquired.then(|| self.permit(bytes, placement)))
    }

    /// Only an idle pool admits an oversized dispatch. Check idleness at
    /// commit, including after any call to the external host accountant.
    fn try_reserve_for_dispatch(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
        allow_progress: bool,
    ) -> VortexResult<bool> {
        self.reserve_demand(bytes, placement, || {
            allow_progress.then_some(Claim::Progress)
        })
    }

    /// Attempt a larger optional read without evicting auxiliary buffers or
    /// exceeding capacity. A refusal leaves the required read to the caller.
    fn try_reserve_optional_for_dispatch(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
    ) -> VortexResult<bool> {
        match self.reserve(bytes, placement, Claim::Demand) {
            Ok(granted) => Ok(granted),
            Err(denied) => denied.backpressure(),
        }
    }

    /// Claim actual transfer bytes under the speculative ceiling. The caller
    /// pairs a successful claim with release_for, just as for demand.
    fn try_reserve_prefetch(&self, bytes: usize, placement: MemoryPlacement) -> bool {
        matches!(self.reserve(bytes, placement, Claim::Prefetch), Ok(true))
    }

    fn reserve(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
        claim: Claim,
    ) -> Result<bool, Denied> {
        if bytes == 0 {
            return Ok(true);
        }
        match placement {
            MemoryPlacement::Host => self.inner.host.pool.reserve(
                bytes,
                claim,
                self.inner.host.accountant.as_deref(),
                &self.inner.queue,
            ),
            MemoryPlacement::Device(dev) => {
                if let Some(device) = self.inner.device_pools.read().get(&dev) {
                    return device.pool.reserve(bytes, claim, None, &self.inner.queue);
                }
                self.inner
                    .device_pools
                    .write()
                    .entry(dev)
                    .or_default()
                    .pool
                    .reserve(bytes, claim, None, &self.inner.queue)
            }
        }
    }

    fn reserve_demand(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
        overshoot: impl FnOnce() -> Option<Claim>,
    ) -> VortexResult<bool> {
        let mut claim = Claim::Demand;
        let mut attempt = self.reserve(bytes, placement, claim);
        if matches!(attempt, Ok(false))
            && let Some(progress) = overshoot()
        {
            claim = progress;
            attempt = self.reserve(bytes, placement, claim);
        }
        // Only a refusal by the external host can be helped by returning
        // auxiliary buffers. They do not spend this pool's soft limit.
        if attempt.is_err() && placement == MemoryPlacement::Host && self.evict_aux_cache(bytes) > 0
        {
            attempt = self.reserve(bytes, placement, claim);
        }
        match attempt {
            Ok(granted) => Ok(granted),
            Err(denied) => denied.backpressure(),
        }
    }

    /// Release raw transfer bytes on their original placement and wake blocked workers.
    #[cfg(test)]
    fn release_for(&self, bytes: usize, placement: MemoryPlacement) {
        self.inner.release(bytes, placement, false);
    }

    /// Bypass soft capacity, evicting auxiliary buffers on hard host pressure.
    fn try_force_reserve_for(&self, bytes: usize, placement: MemoryPlacement) -> VortexResult<()> {
        let mut attempt = self.reserve(bytes, placement, Claim::Pioneer);
        if attempt.is_err() && self.evict_aux_cache(bytes) > 0 {
            attempt = self.reserve(bytes, placement, Claim::Pioneer);
        }
        match attempt {
            Ok(true) => Ok(()),
            Ok(false) => Err(vortex_err!("segment reservation overflow")),
            Err(denied) => Err(denied.error),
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
        self.inner.host.pool.total()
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
        let _callbacks = self.accountant().map(|_| Callbacks::enter());
        if matches!(intent, BudgetIntent::Prefetch) {
            return Ok(if self.try_reserve_prefetch(bytes, placement) {
                BudgetAcquire::Granted(self.permit(bytes, placement))
            } else {
                BudgetAcquire::Declined
            });
        }
        // Subscribe before testing capacity so a concurrent release cannot be missed.
        let waiter = self.inner.queue.waiter();
        if self.reserve_demand(bytes, placement, || match intent {
            BudgetIntent::Demand(key) if self.is_global_pioneer(key) => Some(Claim::Pioneer),
            _ => None,
        })? {
            Ok(BudgetAcquire::Granted(self.permit(bytes, placement)))
        } else {
            Ok(BudgetAcquire::Blocked(waiter))
        }
    }

    fn permit(&self, bytes: usize, placement: MemoryPlacement) -> SegmentPermit {
        SegmentPermit {
            inner: Arc::clone(&self.inner),
            bytes,
            placement,
        }
    }

    /// Acquire a Host permit even above soft capacity, respecting hard host limits.
    pub fn try_force_acquire(&self, bytes: usize) -> VortexResult<SegmentPermit> {
        self.try_force_acquire_for(bytes, MemoryPlacement::Host)
    }

    /// Acquire a permit even above soft capacity, respecting hard host limits.
    pub fn try_force_acquire_for(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
    ) -> VortexResult<SegmentPermit> {
        let _callbacks = self.accountant().map(|_| Callbacks::enter());
        self.try_force_reserve_for(bytes, placement)?;
        Ok(self.permit(bytes, placement))
    }

    /// A required realignment cannot wait on the allocation it is copying.
    /// Hold both grants simultaneously and surface a hard refusal.
    pub(crate) fn reserve_copy(&self, bytes: usize) -> VortexResult<CachedPermit> {
        let _callbacks = self.accountant().map(|_| Callbacks::enter());
        let mut attempt = self.reserve(bytes, MemoryPlacement::Host, Claim::Copy);
        if attempt.is_err() && self.evict_aux_cache(bytes) > 0 {
            attempt = self.reserve(bytes, MemoryPlacement::Host, Claim::Copy);
        }
        match attempt {
            Ok(true) => Ok(CachedPermit {
                inner: Arc::clone(&self.inner),
                bytes,
                placement: MemoryPlacement::Host,
            }),
            Ok(false) => Err(vortex_err!("copy reservation overflow")),
            Err(denied) => Err(denied.error),
        }
    }

    /// Account external `cached_bytes` retained outside `SegmentCache` (e.g., `IoScheduler` `EntryState::Held`),
    /// returning `Some(CachedPermit)` if within budget or `None` if full.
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
        let _callbacks = self.accountant().map(|_| Callbacks::enter());
        let granted = self.reserve(bytes, placement, Claim::Cache).ok()?;
        granted.then(|| CachedPermit {
            inner: Arc::clone(&self.inner),
            bytes,
            placement,
        })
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
}

impl fmt::Debug for SegmentPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentPermit")
            .field("bytes", &self.bytes)
            .field("placement", &self.placement)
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
        }
    }

    /// Merges `other`'s bytes into `self` without waking waiters prematurely (when placements match).
    pub fn merge(&mut self, mut other: Self) {
        if Arc::ptr_eq(&self.inner, &other.inner) && self.placement == other.placement {
            self.bytes = self.bytes.saturating_add(other.bytes);
            other.bytes = 0;
        }
    }
}

impl Drop for SegmentPermit {
    fn drop(&mut self) {
        self.inner.release(self.bytes, self.placement, false);
    }
}

/// RAII permit accounting externally held `cached_bytes` (e.g., `IoScheduler` `EntryState::Held`).
pub struct CachedPermit {
    inner: Arc<SegmentBudgetInner>,
    bytes: usize,
    placement: MemoryPlacement,
}

impl fmt::Debug for CachedPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedPermit")
            .field("bytes", &self.bytes)
            .field("placement", &self.placement)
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
        self.inner.release(self.bytes, self.placement, true);
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod claims;
