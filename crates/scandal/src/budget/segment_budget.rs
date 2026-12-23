//! Relaxed segment-only `SegmentBudget` with Global Pioneer overshoot & 75% Prefetch gate (`R3`, `R4`, `S0`, `S9`).

use crate::sync::CallbackPanicGuard;
use std::cmp::Ordering as CmpOrdering;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Wake;

use parking_lot::{Mutex, RwLock};
use rustc_hash::FxHashMap;
use vortex_error::{VortexError, VortexResult, vortex_err};

use crate::io::read_batch::unclaimed::UnclaimedBatchIndex;
use crate::io::{DeviceId, MemoryPlacement};
use crate::sync::{WaitQueue, Waiter};

mod backing;
mod pool;
mod reclaim;
pub(crate) use reclaim::Reclaimable;

use backing::HostPool;
pub(crate) use backing::{PublicationGuard, guard_host, import_host};

use pool::{Pool, ReservationPolicy};

/// Pluggable host memory accounting callback bridging [`SegmentBudget`] Host RAM reservations
/// (`active_bytes` + `SegmentCache` + external `ResidentBytesPermit`s) into an embedding engine's
/// unified memory pool (e.g. DataFusion's `FairSpillPool` / `GreedyMemoryPool`).
///
/// Implementations must be non-blocking (`Send + Sync + 'static`, zero `.await` or syscalls).
pub trait HostMemoryAccountant: fmt::Debug + Send + Sync + 'static {
    /// Attempts to reserve `bytes` from the external host memory pool.
    fn try_grow(&self, bytes: usize) -> VortexResult<()>;

    /// Releases `bytes` previously reserved via [`Self::try_grow`] back to the external host memory pool.
    fn shrink(&self, bytes: usize);
}

/// Deterministic Global Pioneer rank `(delivery_row_start, depth)` (`DESIGN.md` §4.2, `R3`, `S0`).
///
/// Orders active workers lexicographically by `(delivery_row_start ASC, depth DESC)` so the worker holding
/// the lowest logical `delivery_row_start` — and deepest nested step (e.g., `NeedElements` at `depth=1`
/// ahead of `NeedOffsets` at `depth=0` for the same parent range) — is uniquely elected the
/// Global Pioneer and guaranteed forward progress without deadlock even on tiny budgets (`2 MiB`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct PioneerKey {
    pub delivery_row_start: u64,
    pub depth: u16,
    pub worker_id: u32,
}

impl PioneerKey {
    /// Constructs a `PioneerKey` for `(delivery_row_start, depth, worker_id)`.
    #[must_use]
    pub const fn new(delivery_row_start: u64, depth: u16, worker_id: u32) -> Self {
        Self {
            delivery_row_start,
            depth,
            worker_id,
        }
    }

    #[inline]
    const fn sort_tuple(self) -> (u64, u16, u32) {
        // Higher `depth` wins on identical `delivery_row_start`, so invert `depth`.
        (
            self.delivery_row_start,
            u16::MAX - self.depth,
            self.worker_id,
        )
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

/// Only ranked demand can exceed capacity, and only while its key qualifies
/// under [`SegmentBudget::is_global_pioneer`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum BudgetIntent {
    /// A worker can claim progress credit when its rank qualifies.
    RankedDemand(PioneerKey),
    /// Wait for capacity without claiming progress credit.
    UnrankedDemand,
    /// Decline immediately when the speculative ceiling would be exceeded.
    Speculative,
}

/// Outcome of attempting to acquire raw segment bytes from [`SegmentBudget`].
#[derive(Debug)]
pub enum BudgetAcquire {
    /// Permit granted (either within capacity or via Global Pioneer overshoot after cache eviction).
    Granted(ActiveBytesPermit),
    /// Speculative `Prefetch` declined (above the speculative ceiling).
    Declined,
    /// Demand stalled on `active_bytes`; wake via epoch-checked [`Waiter`] when permits release.
    Blocked(Waiter),
}

struct PioneerRegistry {
    /// Count of active registrations per `PioneerKey` (min key = current Global Pioneer).
    active: BTreeMap<PioneerKey, u32>,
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

struct SegmentPools {
    unclaimed: UnclaimedBatchIndex,
    host: Arc<HostPool>,
    caches: Mutex<Vec<std::sync::Weak<dyn Reclaimable>>>,
    device_pools: Arc<RwLock<FxHashMap<DeviceId, DevicePool>>>,
    pioneers: Mutex<PioneerRegistry>,
    queue: WaitQueue,
}

impl Drop for SegmentPools {
    fn drop(&mut self) {
        if let Some(host) = &self.host.accountant {
            // Escaped byte buffers retain their actual charges, but no
            // scheduler can ever use the pool's rounded spare again.
            let _callbacks = CallbackPanicGuard::enter();
            self.host.pool.retire(host.as_ref());
        }
    }
}

impl SegmentPools {
    fn release(&self, bytes: usize, placement: MemoryPlacement, is_resident: bool) {
        if bytes == 0 {
            return;
        }
        let _callbacks = CallbackPanicGuard::enter();
        match placement {
            MemoryPlacement::Host => self.host.release(bytes, is_resident),
            MemoryPlacement::Device(dev) => {
                if let Some(device) = self.device_pools.read().get(&dev) {
                    device.pool.release(bytes, is_resident, None, false);
                }
            }
        }
        let _ = self.queue.notify_all();
    }
}

/// Relaxed segment-only memory budget (`DESIGN.md` §0.7, §4.2, `R3`, `R4`, `S0`, `S9`).
///
/// Active transfers and cached segments spend one total per placement.
/// Prefetch stops at 75% utilization or a lower host target. Demand can exhaust capacity, and the
/// global pioneer can exceed it to make progress. Every host claim must
/// still fit the external [`HostMemoryAccountant`] hard ceiling.
#[derive(Clone)]
pub struct SegmentBudget {
    reserve_host_io: bool,
    pools: Arc<SegmentPools>,
}

impl fmt::Debug for SegmentBudget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentBudget")
            .field("capacity_bytes", &self.capacity_bytes())
            .field("active_bytes", &self.active_bytes())
            .field("resident_bytes", &self.resident_bytes())
            .field("has_accountant", &self.pools.host.accountant.is_some())
            .finish()
    }
}

/// A consumer can release input without waiting for more storage. This
/// obligation carries no byte charge and ends at the next suspension.
pub(crate) struct InputProgressGuard(Arc<SegmentPools>);

impl Drop for InputProgressGuard {
    fn drop(&mut self) {
        if self.0.host.pool.end_turn() {
            let _ = self.0.queue.notify_all();
        }
    }
}

/// The first notification consumes this wait. A wake does not promise
/// that the host will poll again (e.g. a dropped stream next() future).
pub(crate) struct InputWait {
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
        let _callbacks = CallbackPanicGuard::enter();
        self.wake.notify_all();
        self.release_progress();
    }

    // Publish interest first. Even if the worker never resumes, either
    // we see the advanced epoch or the wake releases this protection.
    pub(crate) fn protect_progress(&self) -> bool {
        self.protected.swap(true, Ordering::AcqRel);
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
        self.pools.host.pool.can_still_release()
    }

    pub(crate) fn unclaimed(&self) -> &UnclaimedBatchIndex {
        &self.pools.unclaimed
    }

    fn start_turn(&self) -> InputProgressGuard {
        self.pools.host.pool.begin_turn();
        InputProgressGuard(Arc::clone(&self.pools))
    }

    pub(crate) fn input_progress_guard(&self) -> Option<InputProgressGuard> {
        self.accountant().map(|_| self.start_turn())
    }

    pub(crate) fn input_wait(&self, wake: &Arc<WaitQueue>) -> Arc<InputWait> {
        debug_assert!(self.accountant().is_some());
        Arc::new(InputWait {
            wake: Arc::clone(wake),
            epoch: wake.epoch(),
            refunds: self.pools.queue.clone(),
            protected: AtomicBool::new(false),
        })
    }
}

/// What can be spent to start this physical transfer.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TransferPolicy {
    Required,
    OptionalCoalescing,
    Speculative,
}

impl SegmentBudget {
    /// Creates a `SegmentBudget` capped at `capacity_bytes` (with single-cached-item cap `capacity_bytes / 2`).
    #[must_use]
    pub fn new(capacity_bytes: usize) -> Self {
        Self {
            reserve_host_io: capacity_bytes < usize::MAX,
            pools: Arc::new(SegmentPools {
                unclaimed: UnclaimedBatchIndex::default(),
                host: HostPool::new(capacity_bytes, None),
                caches: Mutex::default(),
                device_pools: Arc::default(),
                pioneers: Mutex::new(PioneerRegistry {
                    active: BTreeMap::new(),
                }),
                queue: WaitQueue::new(),
            }),
        }
    }

    /// Bind a host accounting domain before registration. Reusing the same
    /// accountant preserves all live state. Changing it creates a new host
    /// domain, sharing device grants and their wake queue only. Live host
    /// grants, cache reclamation and progress remain with the original
    /// domain, since transferring them would charge the wrong accountant.
    /// The new domain inherits the current prefetch target by value.
    #[must_use]
    pub fn with_accountant(self, accountant: Arc<dyn HostMemoryAccountant>) -> Self {
        if self
            .accountant()
            .is_some_and(|current| Arc::ptr_eq(current, &accountant))
        {
            return self;
        }
        let host = HostPool::new(self.capacity_bytes(), Some(accountant));
        host.pool
            .set_prefetch_target(self.pools.host.pool.prefetch_target());
        Self {
            reserve_host_io: true,
            pools: Arc::new(SegmentPools {
                unclaimed: UnclaimedBatchIndex::default(),
                host,
                caches: Mutex::default(),
                device_pools: Arc::clone(&self.pools.device_pools),
                pioneers: Mutex::new(PioneerRegistry {
                    active: BTreeMap::new(),
                }),
                queue: self.pools.queue.clone(),
            }),
        }
    }

    /// Returns the attached [`HostMemoryAccountant`], if any.
    #[must_use]
    pub fn accountant(&self) -> Option<&Arc<dyn HostMemoryAccountant>> {
        self.pools.host.accountant.as_ref()
    }

    /// Whether a reusable file may retain buffers charged to this budget.
    /// Reservations against a host accountant must end with the execution.
    #[must_use]
    pub fn allows_file_retention(&self) -> bool {
        self.accountant().is_none()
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
        self.pools.host.pool.can_cache_segment(bytes)
    }

    /// Configured soft/hard capacity in bytes.
    #[must_use]
    pub fn capacity_bytes(&self) -> usize {
        self.pools.host.pool.capacity_bytes()
    }

    /// Bytes currently held by active [`ActiveBytesPermit`]s (`active_bytes`).
    #[inline]
    #[must_use]
    pub fn active_bytes(&self) -> usize {
        self.pools.host.pool.active_bytes()
    }

    /// Live backing bytes after publication, including exported aliases that outlive eviction.
    /// An exported alias keeps its entire allocation charged after eviction.
    #[must_use]
    pub fn resident_bytes(&self) -> usize {
        self.pools.host.pool.resident_bytes()
    }

    /// Limit new host prefetches to a total of `bytes` across active and resident
    /// charges, including demand. All clones sharing this host pool see the change.
    /// The usual 75% ceiling still applies. Pass `None` to restore that default.
    /// Lowering the target leaves existing grants and demand capacity unchanged.
    pub fn set_prefetch_target(&self, bytes: Option<usize>) {
        self.pools.host.pool.set_prefetch_target(bytes);
    }

    /// Whether a speculative host read fits under the current prefetch ceiling.
    #[inline]
    #[must_use]
    pub fn allows_prefetch(&self, bytes: usize) -> bool {
        self.total_bytes().saturating_add(bytes) <= self.pools.host.pool.prefetch_ceiling()
    }

    /// Lock-free remaining byte headroom below the current host prefetch ceiling (`R3`).
    #[inline]
    #[must_use]
    pub fn prefetch_headroom_bytes(&self) -> usize {
        self.pools
            .host
            .pool
            .prefetch_ceiling()
            .saturating_sub(self.total_bytes())
    }

    /// Read-only fast check for whether a speculative `Prefetch` of `bytes` on `placement` fits
    /// below the corresponding host or device ceiling.
    #[inline]
    #[must_use]
    pub fn allows_prefetch_for(&self, bytes: usize, placement: MemoryPlacement) -> bool {
        match placement {
            MemoryPlacement::Host => self.allows_prefetch(bytes),
            MemoryPlacement::Device(dev) => {
                let pools = self.pools.device_pools.read();
                match pools.get(&dev) {
                    Some(device) if device.configured => {
                        device.pool.total_bytes().saturating_add(bytes)
                            <= device.pool.prefetch_ceiling()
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
            let mut pools = self.pools.device_pools.write();
            let device = pools.entry(device_id).or_default();
            device.pool.set_capacity_bytes(max_bytes);
            device.configured = true;
        }
        let _ = self.pools.queue.notify_all();
    }

    /// Configured byte ceiling for `device_id`, if registered via [`Self::with_device_limit`].
    #[must_use]
    pub fn device_capacity_bytes(&self, device_id: DeviceId) -> Option<usize> {
        self.pools
            .device_pools
            .read()
            .get(&device_id)
            .filter(|device| device.configured)
            .map(|device| device.pool.capacity_bytes())
    }

    /// Sample the ceiling and usage under one device registry guard.
    pub(crate) fn available_device_bytes(&self, device_id: DeviceId) -> usize {
        self.pools
            .device_pools
            .read()
            .get(&device_id)
            .map_or(usize::MAX, |device| {
                let capacity = if device.configured {
                    device.pool.capacity_bytes()
                } else {
                    usize::MAX
                };
                capacity.saturating_sub(device.pool.total_bytes())
            })
    }

    /// Device VRAM bytes currently in use (`active_bytes`) on `device_id`.
    #[must_use]
    pub fn device_active_bytes(&self, device_id: DeviceId) -> usize {
        self.pools
            .device_pools
            .read()
            .get(&device_id)
            .map_or(0, |device| device.pool.active_bytes())
    }

    /// Device VRAM bytes currently retained as external `Held` slices on `device_id`.
    #[must_use]
    pub fn device_resident_bytes(&self, device_id: DeviceId) -> usize {
        self.pools
            .device_pools
            .read()
            .get(&device_id)
            .map_or(0, |device| device.pool.resident_bytes())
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
            allow_soft_overshoot.then_some(ReservationPolicy::AllowOvershoot)
        })
    }

    /// Only the permit can refund a successful reservation. Its pool cannot
    /// change when a builder attaches a new accountant to another handle.
    pub(crate) fn acquire_transfer(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
        transfer_policy: TransferPolicy,
    ) -> VortexResult<Option<ActiveBytesPermit>> {
        let _callbacks = self.accountant().map(|_| CallbackPanicGuard::enter());
        let acquired = match transfer_policy {
            TransferPolicy::Speculative => self.try_reserve_speculative(bytes, placement),
            TransferPolicy::OptionalCoalescing => {
                self.try_reserve_optional_for_dispatch(bytes, placement)?
            }
            TransferPolicy::Required => self.try_reserve_for_dispatch(bytes, placement, true)?,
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
            allow_progress.then_some(ReservationPolicy::AllowOneOversize)
        })
    }

    /// Attempt a larger optional read without evicting auxiliary buffers or
    /// exceeding capacity. A refusal leaves the required read to the caller.
    fn try_reserve_optional_for_dispatch(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
    ) -> VortexResult<bool> {
        match self.reserve(bytes, placement, ReservationPolicy::WithinCapacity) {
            Ok(granted) => Ok(granted),
            Err(denied) => denied.backpressure(),
        }
    }

    /// Claim actual transfer bytes under the speculative ceiling. The caller
    /// pairs a successful claim with release_for, just as for demand.
    fn try_reserve_speculative(&self, bytes: usize, placement: MemoryPlacement) -> bool {
        matches!(
            self.reserve(bytes, placement, ReservationPolicy::SpeculativeCeiling),
            Ok(true)
        )
    }

    fn reserve(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
        policy: ReservationPolicy,
    ) -> Result<bool, Denied> {
        if bytes == 0 {
            return Ok(true);
        }
        match placement {
            MemoryPlacement::Host => self.pools.host.pool.reserve(
                bytes,
                policy,
                self.pools.host.accountant.as_deref(),
                &self.pools.queue,
            ),
            MemoryPlacement::Device(dev) => {
                if let Some(device) = self.pools.device_pools.read().get(&dev) {
                    return device.pool.reserve(bytes, policy, None, &self.pools.queue);
                }
                self.pools
                    .device_pools
                    .write()
                    .entry(dev)
                    .or_default()
                    .pool
                    .reserve(bytes, policy, None, &self.pools.queue)
            }
        }
    }

    fn reserve_demand(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
        overshoot: impl FnOnce() -> Option<ReservationPolicy>,
    ) -> VortexResult<bool> {
        let mut attempt =
            self.reserve_required(bytes, placement, ReservationPolicy::WithinCapacity);
        if matches!(attempt, Ok(false))
            && let Some(progress) = overshoot()
        {
            attempt = self.reserve(bytes, placement, progress);
        }
        match attempt {
            Ok(granted) => Ok(granted),
            Err(denied) => denied.backpressure(),
        }
    }

    /// Release raw transfer bytes on their original placement and wake blocked workers.
    #[cfg(test)]
    fn release_for(&self, bytes: usize, placement: MemoryPlacement) {
        self.pools.release(bytes, placement, false);
    }

    /// Bypass soft capacity, evicting auxiliary buffers on hard host pressure.
    fn try_force_reserve_for(&self, bytes: usize, placement: MemoryPlacement) -> VortexResult<()> {
        match self.reserve_required(bytes, placement, ReservationPolicy::AllowOvershoot) {
            Ok(true) => Ok(()),
            Ok(false) => Err(vortex_err!("segment reservation overflow")),
            Err(denied) => Err(denied.error),
        }
    }

    /// Epoch-checked [`Waiter`] notified whenever Host or Device bytes release or Pioneer rank shifts.
    #[must_use]
    pub fn waiter(&self) -> Waiter {
        self.pools.queue.waiter()
    }

    /// Total tracked raw segment bytes (`active_bytes + resident_bytes`).
    #[must_use]
    pub fn total_bytes(&self) -> usize {
        self.pools.host.pool.total_bytes()
    }

    /// Registers an active worker/morsel rank in the Pioneer set, returning an RAII [`PioneerRegistration`].
    #[must_use]
    pub fn register_pioneer(&self, key: PioneerKey) -> PioneerRegistration {
        {
            let mut reg = self.pools.pioneers.lock();
            *reg.active.entry(key).or_insert(0) += 1;
        }
        PioneerRegistration {
            pools: Arc::clone(&self.pools),
            key,
            released: false,
        }
    }

    /// Returns `true` if `candidate` is currently at or ahead of the Global Pioneer rank.
    #[must_use]
    pub fn is_global_pioneer(&self, candidate: PioneerKey) -> bool {
        let reg = self.pools.pioneers.lock();
        match reg.active.keys().next().copied() {
            Some(min_key) => candidate <= min_key,
            None => true,
        }
    }

    /// Returns the current Global Pioneer key, if any worker is registered.
    #[must_use]
    pub fn current_pioneer(&self) -> Option<PioneerKey> {
        self.pools.pioneers.lock().active.keys().next().copied()
    }

    /// Attempts to reserve `bytes` under `intent` on Host RAM, surfacing hard [`HostMemoryAccountant`]
    /// errors when no active `active_bytes` remain to release memory (`Err(err)`), or returning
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
    /// enforcing per-device byte ceilings, prefetch gates, and Global Pioneer deadlock freedom!
    pub fn try_acquire_for(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
        intent: BudgetIntent,
    ) -> BudgetAcquire {
        match self.try_acquire_for_checked(bytes, placement, intent) {
            Ok(outcome) => outcome,
            Err(_) => {
                if matches!(intent, BudgetIntent::Speculative) {
                    BudgetAcquire::Declined
                } else {
                    BudgetAcquire::Blocked(self.pools.queue.waiter())
                }
            }
        }
    }

    /// Checked variant of [`Self::try_acquire_for`] that surfaces hard [`HostMemoryAccountant`]
    /// rejection (`Err(err)`) when `active_bytes == 0` and all cached segments have been evicted.
    pub fn try_acquire_for_checked(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
        intent: BudgetIntent,
    ) -> VortexResult<BudgetAcquire> {
        let _callbacks = self.accountant().map(|_| CallbackPanicGuard::enter());
        if matches!(intent, BudgetIntent::Speculative) {
            return Ok(if self.try_reserve_speculative(bytes, placement) {
                BudgetAcquire::Granted(self.permit(bytes, placement))
            } else {
                BudgetAcquire::Declined
            });
        }
        // Subscribe before testing capacity so a concurrent release cannot be missed.
        let waiter = self.pools.queue.waiter();
        if self.reserve_demand(bytes, placement, || match intent {
            BudgetIntent::RankedDemand(key) if self.is_global_pioneer(key) => {
                Some(ReservationPolicy::AllowOvershoot)
            }
            _ => None,
        })? {
            Ok(BudgetAcquire::Granted(self.permit(bytes, placement)))
        } else {
            Ok(BudgetAcquire::Blocked(waiter))
        }
    }

    fn permit(&self, bytes: usize, placement: MemoryPlacement) -> ActiveBytesPermit {
        ActiveBytesPermit {
            pools: Arc::clone(&self.pools),
            bytes,
            placement,
        }
    }

    /// Acquire a Host permit even above soft capacity, respecting hard host limits.
    pub fn try_force_acquire(&self, bytes: usize) -> VortexResult<ActiveBytesPermit> {
        self.try_force_acquire_for(bytes, MemoryPlacement::Host)
    }

    /// Acquire a permit even above soft capacity, respecting hard host limits.
    pub fn try_force_acquire_for(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
    ) -> VortexResult<ActiveBytesPermit> {
        let _callbacks = self.accountant().map(|_| CallbackPanicGuard::enter());
        self.try_force_reserve_for(bytes, placement)?;
        Ok(self.permit(bytes, placement))
    }

    /// Reserve a separate host allocation for retention,
    /// returning `Some(ResidentBytesPermit)` if within budget or `None` if full.
    pub fn try_reserve_resident_bytes(&self, bytes: usize) -> Option<ResidentBytesPermit> {
        self.try_reserve_resident_bytes_for(bytes, MemoryPlacement::Host)
    }

    /// Reserve a separate allocation for retention on `placement` (`Host` or `Device(DeviceId)`),
    /// returning `Some(ResidentBytesPermit)` if within budget or `None` if full.
    pub fn try_reserve_resident_bytes_for(
        &self,
        bytes: usize,
        placement: MemoryPlacement,
    ) -> Option<ResidentBytesPermit> {
        let _callbacks = self.accountant().map(|_| CallbackPanicGuard::enter());
        let granted = self
            .reserve(bytes, placement, ReservationPolicy::Resident)
            .ok()?;
        granted.then(|| ResidentBytesPermit {
            pools: Arc::clone(&self.pools),
            bytes,
            placement,
        })
    }
}

/// RAII registration of an active worker's `(delivery_row_start, depth)` rank in [`SegmentBudget`].
///
/// When the current Global Pioneer finishes or advances its rank, dropping/updating wakes blocked
/// workers so the next lowest `(delivery_row_start, depth)` worker immediately becomes Pioneer (`S0`).
pub struct PioneerRegistration {
    pools: Arc<SegmentPools>,
    key: PioneerKey,
    released: bool,
}

impl fmt::Debug for PioneerRegistration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PioneerRegistration")
            .field("key", &self.key)
            .finish()
    }
}

impl PioneerRegistration {
    /// Returns the registered `PioneerKey`.
    #[must_use]
    pub const fn key(&self) -> PioneerKey {
        self.key
    }

    /// Updates this guard's `(delivery_row_start, depth)` (e.g., transitioning `NeedOffsets` `depth=0` ->
    /// `NeedElements` `depth=1`, or advancing to the next morsel), waking waiters if Pioneer rank shifted.
    pub fn update(&mut self, next_key: PioneerKey) {
        if self.key == next_key {
            return;
        }
        let pioneer_changed = {
            let mut reg = self.pools.pioneers.lock();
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
            let _ = self.pools.queue.notify_all();
        }
    }
}

impl Drop for PioneerRegistration {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let was_pioneer = {
            let mut reg = self.pools.pioneers.lock();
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
            let _ = self.pools.queue.notify_all();
        }
    }
}

/// RAII permit accounting `active_bytes` in [`SegmentBudget`] (`Host` RAM or `Device` VRAM).
pub struct ActiveBytesPermit {
    pools: Arc<SegmentPools>,
    bytes: usize,
    placement: MemoryPlacement,
}

impl fmt::Debug for ActiveBytesPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActiveBytesPermit")
            .field("bytes", &self.bytes)
            .field("placement", &self.placement)
            .finish()
    }
}

impl ActiveBytesPermit {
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

    /// Move the exact transfer charge into an optional device cache
    /// entry without exposing a refund between the two owners. The
    /// publisher wakes blocked drivers once the entry is visible.
    pub(crate) fn retain_device(&mut self) -> Option<(ResidentBytesPermit, WaitQueue)> {
        let MemoryPlacement::Device(id) = self.placement else {
            return None;
        };
        let pools = self.pools.device_pools.read();
        let pool = &pools.get(&id)?.pool;
        if self.bytes == 0
            || !pool.can_cache_segment(self.bytes)
            || pool.total_bytes() > pool.capacity_bytes()
        {
            return None;
        }
        pool.publish(self.bytes);
        let permit = ResidentBytesPermit {
            pools: Arc::clone(&self.pools),
            bytes: std::mem::take(&mut self.bytes),
            placement: self.placement,
        };
        Some((permit, self.pools.queue.clone()))
    }

    /// Splits `split_bytes` off into an independent `ActiveBytesPermit` without touching atomics.
    pub fn split(&mut self, split_bytes: usize) -> Self {
        let taken = split_bytes.min(self.bytes);
        self.bytes -= taken;
        Self {
            pools: Arc::clone(&self.pools),
            bytes: taken,
            placement: self.placement,
        }
    }

    /// Merges `other`'s bytes into `self` without waking waiters prematurely (when placements match).
    pub fn merge(&mut self, mut other: Self) {
        if Arc::ptr_eq(&self.pools, &other.pools) && self.placement == other.placement {
            self.bytes = self.bytes.saturating_add(other.bytes);
            other.bytes = 0;
        }
    }
}

impl Drop for ActiveBytesPermit {
    fn drop(&mut self) {
        self.pools.release(self.bytes, self.placement, false);
    }
}

/// RAII permit accounting externally held `resident_bytes` (e.g., `IoScheduler` `DemandEntryState::Held`).
pub struct ResidentBytesPermit {
    pools: Arc<SegmentPools>,
    bytes: usize,
    placement: MemoryPlacement,
}

impl fmt::Debug for ResidentBytesPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResidentBytesPermit")
            .field("bytes", &self.bytes)
            .field("placement", &self.placement)
            .finish()
    }
}

impl ResidentBytesPermit {
    /// Bytes accounted as `resident_bytes`.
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

impl Drop for ResidentBytesPermit {
    fn drop(&mut self) {
        self.pools.release(self.bytes, self.placement, true);
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod claims;
