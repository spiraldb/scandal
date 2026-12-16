//! Process-wide shareable [`ScanRuntime`] coordinating [`SegmentBudget`], [`IoScheduler`],
//! [`S3FifoCache`](scandal::budget::S3FifoCache), and multi-table
//! [`RuntimeIoRouter`] / [`SharedIoPump`] across concurrent scans.

mod block_cache;
mod blocks;
mod builder;
mod local;
mod namespace;
mod router;
#[cfg(test)]
mod tests;

use std::fmt;
use std::io;
use std::ops::Deref;
use std::path::Path;
use std::sync::{Arc, Weak};

use bytes::Bytes;
use object_store::ObjectStore;
use object_store::path::Path as ObjectPath;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use vortex_error::VortexResult;

use crate::SharedIoPump;
use crate::object_store_driver::DiscoveryReceipt;
use crate::shared_pump::PumpActivityGuard;
use scandal::budget::{S3FifoStats, SegmentBudget};
use scandal::cache::{CacheWriterGuard, ScanKvCache};
use scandal::host::HostIoDriver;
use scandal::io::{
    CoalesceConfig, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectRevision, ObjectSpec,
};
use scandal::kernel::ObjectLatencyProfile;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanBuilder, ScanOrder};
use scandal::plan::Plan;

pub use self::blocks::RuntimeBlockCache;
pub use self::builder::ScanRuntimeBuilder;
pub use self::local::LocalFileSnapshot;
pub use self::namespace::StoreNamespace;
pub use self::router::{RuntimeBlockKey, RuntimeIoRouter};

/// Default process-wide `SegmentBudget` capacity when none is specified (`256 MiB`).
pub const DEFAULT_RUNTIME_BUDGET_BYTES: usize = 256 * 1024 * 1024;

/// Default `S3FifoCache` data queue capacity (`16 MiB`).
pub const DEFAULT_RUNTIME_PAGE_CACHE_DATA_BYTES: usize = 16 * 1024 * 1024;

/// Default `S3FifoCache` pinned metadata/dictionary tier capacity (`4 MiB`).
pub const DEFAULT_RUNTIME_PAGE_CACHE_PINNED_BYTES: usize = 4 * 1024 * 1024;

/// Default fixed block size (`256 KiB`) for [`ScanRuntimeBuilder::with_block_cache`].
pub const DEFAULT_RUNTIME_BLOCK_CACHE_BLOCK_BYTES: usize = 256 * 1024;

/// RAII activity guard keeping [`ScanRuntime`]'s shared [`SharedIoPump`] active across
/// concurrent metadata/footer inspections while sibling scan partitions start and finish.
pub struct RuntimePumpGuard {
    _activity: PumpActivityGuard,
}

impl fmt::Debug for RuntimePumpGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RuntimePumpGuard").finish()
    }
}

// Raw IDs deduplicate into one persistent registration. Each scoped lease owns
// a separate claim, including while its driver is being installed.
#[derive(Default)]
struct ObjectOwners {
    persistent: bool,
    leases: usize,
}

type Registrations = Arc<Mutex<FxHashMap<ObjectId, ObjectOwners>>>;

/// Refcounted RAII lease over an [`ObjectId`] registered on a [`ScanRuntime`].
///
/// The last lease retires the scheduler entry and route unless the same identity
/// also has a persistent registration. See [`ScanRuntime::unregister_object`].
pub struct ObjectLease {
    id: ObjectId,
    byte_len: Option<u64>,
    scheduler: Weak<IoScheduler>,
    io_router: Weak<RuntimeIoRouter>,
    registrations: Registrations,
    armed: bool,
}

impl fmt::Debug for ObjectLease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectLease")
            .field("id", &self.id)
            .field("byte_len", &self.byte_len)
            .field("armed", &self.armed)
            .finish()
    }
}

impl Clone for ObjectLease {
    fn clone(&self) -> Self {
        if self.armed {
            self.registrations.lock().entry(self.id).or_default().leases += 1;
        }
        Self {
            id: self.id,
            byte_len: self.byte_len,
            scheduler: Weak::clone(&self.scheduler),
            io_router: Weak::clone(&self.io_router),
            registrations: Arc::clone(&self.registrations),
            armed: self.armed,
        }
    }
}

impl Deref for ObjectLease {
    type Target = ObjectId;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.id
    }
}

impl ObjectLease {
    /// Returns the registered [`ObjectId`].
    #[inline]
    #[must_use]
    pub const fn id(&self) -> ObjectId {
        self.id
    }

    /// Returns the known byte length of the registered object, if available.
    #[inline]
    #[must_use]
    pub const fn byte_len(&self) -> Option<u64> {
        self.byte_len
    }

    /// Converts this lease into a persistent registration. Repeated conversions for the
    /// same ID share one pin until [`ScanRuntime::unregister_object`].
    #[must_use]
    pub fn into_raw(mut self) -> ObjectId {
        let mut registrations = self.registrations.lock();
        let owners = registrations.entry(self.id).or_default();
        owners.persistent = true;
        owners.leases -= 1;
        self.armed = false;
        self.id
    }
}

impl Drop for ObjectLease {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        let mut counts = self.registrations.lock();
        let Some(owners) = counts.get_mut(&self.id) else {
            return;
        };
        owners.leases -= 1;
        if owners.persistent || owners.leases != 0 {
            return;
        }
        counts.remove(&self.id);
        if let Some(sched) = self.scheduler.upgrade() {
            sched.unregister_guarded(self.id, counts);
        } else {
            drop(counts);
        }
        if let Some(router) = self.io_router.upgrade() {
            router.unregister(self.id);
        }
    }
}

/// Process-wide shareable `scandal` runtime coordinating a single [`SegmentBudget`], [`IoScheduler`],
/// an optional [`RuntimeBlockCache`], and [`SharedIoPump`] across concurrent scans.
pub struct ScanRuntime {
    budget: Arc<SegmentBudget>,
    scheduler: Arc<IoScheduler>,
    block_cache: Option<Arc<RuntimeBlockCache>>,
    block_size_bytes: Option<usize>,
    kv_cache: Option<Arc<ScanKvCache>>,
    kv_writer_guard: Option<CacheWriterGuard>,
    io_router: Arc<RuntimeIoRouter>,
    pump: Arc<SharedIoPump>,
    registrations: Registrations,
    io_limits: IoLimits,
}

impl Drop for ScanRuntime {
    fn drop(&mut self) {
        let _ = self.kv_writer_guard.take();
        let _ = self.clear_caches();
    }
}

impl fmt::Debug for ScanRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScanRuntime")
            .field("budget", &self.budget)
            .field("scheduler", &self.scheduler)
            .field("has_block_cache", &self.block_cache.is_some())
            .field("block_size_bytes", &self.block_size_bytes)
            .field("has_kv_cache", &self.kv_cache.is_some())
            .field("io_limits", &self.io_limits)
            .finish()
    }
}

impl ScanRuntime {
    /// Creates a `ScanRuntime` with `memory_budget_bytes` and default I/O and cache settings.
    #[must_use]
    pub fn new(memory_budget_bytes: usize) -> Arc<Self> {
        Self::builder()
            .with_memory_budget_bytes(memory_budget_bytes)
            .build()
    }

    /// Returns a [`ScanRuntimeBuilder`] for configuring memory budget, accountant, I/O limits,
    /// and `S3FifoCache`.
    #[must_use]
    pub fn builder() -> ScanRuntimeBuilder {
        ScanRuntimeBuilder::new()
    }

    /// Shared [`SegmentBudget`] governing all in-flight and cached segments on this runtime.
    #[must_use]
    pub const fn budget(&self) -> &Arc<SegmentBudget> {
        &self.budget
    }

    /// Shared [`IoScheduler`] coordinating concurrency, coalescing, and pioneer priority.
    #[must_use]
    pub const fn scheduler(&self) -> &Arc<IoScheduler> {
        &self.scheduler
    }

    /// Optional native block-aligned [`RuntimeBlockCache`] serving [`RuntimeIoRouter`] reads.
    #[must_use]
    pub const fn block_cache(&self) -> Option<&Arc<RuntimeBlockCache>> {
        self.block_cache.as_ref()
    }

    /// Configured block size in bytes for the native [`RuntimeIoRouter`] block cache, if enabled.
    #[must_use]
    pub const fn block_cache_block_size(&self) -> Option<usize> {
        self.block_size_bytes
    }

    /// Total block-level cache hits observed by [`RuntimeIoRouter`]'s [`RuntimeBlockCache`].
    #[must_use]
    pub fn block_cache_hits(&self) -> u64 {
        self.block_cache.as_ref().map_or(0, |bc| bc.stats().hits)
    }

    /// Total block-level cache misses observed by [`RuntimeIoRouter`]'s [`RuntimeBlockCache`].
    #[must_use]
    pub fn block_cache_misses(&self) -> u64 {
        self.block_cache.as_ref().map_or(0, |bc| bc.stats().misses)
    }

    /// Total resident bytes (`pinned + small + main`) currently held in [`RuntimeIoRouter`]'s
    /// [`RuntimeBlockCache`] and charged to the [`HostMemoryAccountant`](scandal::budget::HostMemoryAccountant).
    #[must_use]
    pub fn block_cache_resident_bytes(&self) -> usize {
        self.block_cache
            .as_ref()
            .map_or(0, |bc| bc.resident_bytes())
    }

    /// Full [`S3FifoStats`] snapshot for [`RuntimeIoRouter`]'s native block cache, if enabled.
    #[must_use]
    pub fn block_cache_stats(&self) -> Option<S3FifoStats> {
        self.block_cache.as_ref().map(|bc| bc.stats())
    }

    /// Optional shared [`ScanKvCache`] serving Tier-0 (`Block` in [`RuntimeIoRouter`]), Tier-1
    /// (`PredicateBitmap`), and Tier-2 (`ScanResult` / `AggregatePartial`) lookups.
    #[must_use]
    pub const fn kv_cache(&self) -> Option<&Arc<ScanKvCache>> {
        self.kv_cache.as_ref()
    }

    /// Multi-object [`RuntimeIoRouter`] dispatching physical reads across registered storage backends.
    #[must_use]
    pub const fn io_router(&self) -> &Arc<RuntimeIoRouter> {
        &self.io_router
    }

    /// Shared [`SharedIoPump`] driving all scans registered on this runtime.
    #[must_use]
    pub const fn pump(&self) -> &Arc<SharedIoPump> {
        &self.pump
    }

    /// Configured [`IoLimits`].
    #[must_use]
    pub const fn io_limits(&self) -> IoLimits {
        self.io_limits
    }

    /// Acquires an RAII [`RuntimePumpGuard`] keeping the shared [`SharedIoPump`] active during
    /// metadata/footer discovery even when sibling scan streams finish concurrently.
    #[must_use]
    pub fn acquire_io_guard(&self) -> RuntimePumpGuard {
        RuntimePumpGuard {
            _activity: self.pump.acquire_activity(),
        }
    }

    /// Opens a [`Scan`] wired directly onto this runtime's shared [`IoScheduler`], [`SegmentBudget`],
    /// and optional [`ScanKvCache`].
    pub fn open_scan(
        &self,
        plan: Arc<Plan>,
        request: ScanRequest,
        order_mode: ScanOrder,
    ) -> vortex_error::VortexResult<Scan> {
        Ok(self.scan_builder(plan, request, order_mode)?.start())
    }

    /// Configures a scan with this runtime's scheduler and optional cache.
    pub fn scan_builder(
        &self,
        plan: Arc<Plan>,
        request: ScanRequest,
        order_mode: ScanOrder,
    ) -> vortex_error::VortexResult<ScanBuilder> {
        let mut builder =
            Scan::builder_with_scheduler(plan, request, Arc::clone(&self.scheduler), order_mode)?
                .with_predicate_timing();
        if let Some(kv) = &self.kv_cache {
            builder = builder.with_kv_cache(Arc::clone(kv));
        }
        Ok(builder)
    }

    /// Registers a local file onto the shared [`IoScheduler`] and `pread` [`RuntimeIoRouter`],
    /// using the open handle and its host snapshot identity.
    pub fn register_local_file(
        &self,
        path: impl AsRef<Path>,
        concurrency: usize,
        coalesce: Option<CoalesceConfig>,
    ) -> io::Result<(ObjectId, u64)> {
        let (lease, len) = self.install_local_file(path.as_ref(), concurrency, coalesce)?;
        Ok((lease.into_raw(), len))
    }

    /// Registers an `ObjectStore` path onto the shared [`IoScheduler`] and [`RuntimeIoRouter`],
    /// scoping `ObjectIdentity` to the `ObjectStore` instance so distinct stores never collide
    /// while repeated registrations on the same store deduplicate cleanly.
    /// Keep the object immutable for the lifetime of all such registrations.
    pub fn register_object_store_path(
        &self,
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
        size: Option<u64>,
        concurrency: usize,
        coalesce: Option<CoalesceConfig>,
    ) -> VortexResult<ObjectId> {
        self.register_object_store_path_leased(store, path, size, concurrency, coalesce)
            .map(ObjectLease::into_raw)
    }

    /// The identity [`Self::register_object_store_path`] registers `path` of `store` under:
    /// scoped to the store instance, so distinct stores never collide.
    #[must_use]
    pub fn object_store_path_identity(
        store: &Arc<dyn ObjectStore>,
        path: &ObjectPath,
    ) -> ObjectIdentity {
        StoreNamespace::for_store(store).scope(ObjectIdentity::named(path.as_ref()))
    }

    /// Registers a caller-supplied identity. Equal identities must refer to the
    /// same immutable bytes across every runtime using the cache. Apply
    /// [`StoreNamespace::scope`] to separate stores with overlapping paths.
    /// Validated revisions supply the backend conditions for each read.
    /// Registration rejects conflicting lengths for an already active revision.
    pub fn register_object_store_with_spec(
        &self,
        spec: ObjectSpec,
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
    ) -> VortexResult<ObjectId> {
        self.register_object_store_with_spec_leased(spec, store, path)
            .map(ObjectLease::into_raw)
    }

    /// Registers an in-memory `Bytes` object onto the shared [`IoScheduler`] and [`RuntimeIoRouter`].
    pub fn register_memory_object(&self, spec: ObjectSpec, data: Bytes) -> ObjectId {
        self.register_memory_object_leased(spec, data).into_raw()
    }

    /// Registers an object backed by an arbitrary [`HostIoDriver`] onto the shared runtime.
    pub fn register_custom_object(
        &self,
        spec: ObjectSpec,
        driver: Arc<dyn HostIoDriver>,
    ) -> VortexResult<ObjectId> {
        Ok(self.register_custom_object_leased(spec, driver)?.into_raw())
    }

    /// Releases the persistent registration shared by all raw IDs for this object.
    /// Active leases keep the scheduler entry and route alive until their final drop.
    /// Returns whether a persistent registration or an unleased route was removed.
    pub fn unregister_object(&self, id: ObjectId) -> bool {
        let mut counts = self.registrations.lock();
        if let Some(owners) = counts.get_mut(&id)
            && owners.leases != 0
        {
            return std::mem::take(&mut owners.persistent);
        }
        counts.remove(&id);
        let s = self.scheduler.unregister_guarded(id, counts);
        let r = self.io_router.unregister(id);
        s || r
    }

    /// Acquire a lease only while this runtime still owns the registration.
    /// Retirement removes its ownership record before releasing the lock.
    #[must_use]
    pub fn lease_object(&self, id: ObjectId, byte_len: Option<u64>) -> Option<ObjectLease> {
        self.registrations.lock().get_mut(&id)?.leases += 1;
        Some(self.new_lease(id, byte_len))
    }

    // Claim an ID and count it in the same critical section as last-lease retirement.
    // File I/O, driver callbacks and route replacement run after releasing the count lock.
    fn register_leased(
        &self,
        spec: ObjectSpec,
        byte_len: Option<u64>,
        default_latency: ObjectLatencyProfile,
    ) -> ObjectLease {
        let mut counts = self.registrations.lock();
        let id = self
            .scheduler
            .register_with_default_latency(spec, default_latency);
        counts.entry(id).or_default().leases += 1;
        drop(counts);
        self.new_lease(id, byte_len)
    }

    fn new_lease(&self, id: ObjectId, byte_len: Option<u64>) -> ObjectLease {
        ObjectLease {
            id,
            byte_len,
            scheduler: Arc::downgrade(&self.scheduler),
            io_router: Arc::downgrade(&self.io_router),
            registrations: Arc::clone(&self.registrations),
            armed: true,
        }
    }

    /// Registers a local file for the lifetime of its [`ObjectLease`] and any other owners.
    pub fn register_local_file_leased(
        &self,
        path: impl AsRef<Path>,
        concurrency: usize,
        coalesce: Option<CoalesceConfig>,
    ) -> io::Result<ObjectLease> {
        self.install_local_file(path.as_ref(), concurrency, coalesce)
            .map(|(lease, _)| lease)
    }

    fn install_local_file(
        &self,
        path: &Path,
        concurrency: usize,
        coalesce: Option<CoalesceConfig>,
    ) -> io::Result<(ObjectLease, u64)> {
        let file = LocalFileSnapshot::open(path)?;
        let lease = self.register_open_file_leased(&file, concurrency, coalesce);
        Ok((lease, file.byte_len()))
    }

    /// Registers a store path for the lifetime of its [`ObjectLease`] and any other owners.
    pub fn register_object_store_path_leased(
        &self,
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
        size: Option<u64>,
        concurrency: usize,
        coalesce: Option<CoalesceConfig>,
    ) -> VortexResult<ObjectLease> {
        let identity = Self::object_store_path_identity(&store, &path);
        let spec = ObjectSpec::new(identity, concurrency, coalesce, size);
        self.register_object_store_with_spec_leased(spec, store, path)
    }

    /// Leased form of [`Self::register_object_store_with_spec`] with the same identity contract.
    pub fn register_object_store_with_spec_leased(
        &self,
        spec: ObjectSpec,
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
    ) -> VortexResult<ObjectLease> {
        let size = spec.object_len_bytes;
        let lease = self.register_leased(spec, size, ObjectLatencyProfile::object_store());
        // Reject inconsistent aliases before touching the incumbent route.
        if let Some(size) = size {
            self.scheduler.check_object_len(lease.id, size)?;
        }
        self.io_router.register_object_store_path_with_size(
            lease.id,
            store,
            path,
            self.scheduler.object_len(lease.id),
        );
        Ok(lease)
    }

    /// Register one isolated, uncached suffix read to discover an object
    /// before opening it. Drop the lease after successful batch delivery,
    /// then bind the verified descriptor for any further requests.
    pub fn register_object_store_discovery(
        &self,
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
        revision: ObjectRevision,
        coalesce: Option<CoalesceConfig>,
    ) -> (ObjectLease, Arc<DiscoveryReceipt>) {
        let identity = ObjectIdentity::unique(path.as_ref()).with_revision(revision);
        let spec = ObjectSpec::new(identity, 1, coalesce, None);
        let lease = self.register_leased(spec, None, ObjectLatencyProfile::object_store());
        let receipt = self.io_router.register_discovery(lease.id(), store, path);
        (lease, receipt)
    }

    /// Retains the buffer for the lifetime of its [`ObjectLease`] and any other owners.
    pub fn register_memory_object_leased(&self, spec: ObjectSpec, data: Bytes) -> ObjectLease {
        let len = Some(u64::try_from(data.len()).unwrap_or(0));
        let lease = self.register_leased(spec, len, ObjectLatencyProfile::in_memory());
        self.io_router.register_memory_object(lease.id, data);
        lease
    }

    /// Registers a custom [`HostIoDriver`] object and returns an RAII [`ObjectLease`].
    pub fn register_custom_object_leased(
        &self,
        spec: ObjectSpec,
        driver: Arc<dyn HostIoDriver>,
    ) -> VortexResult<ObjectLease> {
        // Rejected registration must not change an existing object's extent,
        // latency profile or lease count, even temporarily.
        self.io_router.validate_route(driver.as_ref())?;
        let known_size = spec.object_len_bytes;
        let default = ObjectLatencyProfile::infer_from_coalesce(spec.coalesce);
        let lease = self.register_leased(spec, known_size, default);
        self.io_router
            .insert_route(lease.id, driver, known_size, true);
        Ok(lease)
    }

    /// Returns the index weight removed. Live aliases keep their allocation grants.
    /// Active scan scopes own their retained segments independently.
    pub fn clear_caches(&self) -> usize {
        self.block_cache
            .as_ref()
            .map_or(0, |cache| cache.clear_reclaimed())
    }
}
