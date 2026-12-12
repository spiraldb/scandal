//! Process-wide shareable [`ScanRuntime`] coordinating [`SegmentBudget`], [`IoScheduler`],
//! [`S3FifoCache`], and multi-table [`RuntimeIoRouter`] / [`SharedIoPump`] across concurrent scans.

mod block_cache;
mod builder;
mod router;
#[cfg(test)]
mod tests;

use std::fmt;
use std::fs;
use std::io;
use std::ops::Deref;
use std::path::Path;
use std::sync::{Arc, Weak};

use bytes::Bytes;
use object_store::ObjectStore;
use object_store::path::Path as ObjectPath;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;

use crate::SharedIoPump;
use crate::shared_pump::PartitionLease;
use scandal::budget::{S3FifoStats, SegmentBudget};
use scandal::cache::{CacheWriterGuard, ScanKvCache};
use scandal::compile::Blueprint;
use scandal::format::ScanRequest;
use scandal::host::HostIoDriver;
use scandal::io::{CoalesceConfig, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec};
use scandal::kernel::ObjectLatencyProfile;
use scandal::plan::Plan;
use scandal::scan::{OrderMode, Scan, ScanBuilder};

pub use self::builder::ScanRuntimeBuilder;
pub use self::router::{RuntimeBlockCache, RuntimeIoRouter};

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
pub struct RuntimeIoGuard {
    _lease: PartitionLease,
}

impl fmt::Debug for RuntimeIoGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RuntimeIoGuard").finish()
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
/// optional [`S3FifoCache`] page & block caches, and [`SharedIoPump`] across multiple concurrent `Scan`s.
pub struct ScanRuntime {
    budget: Arc<SegmentBudget>,
    scheduler: Arc<IoScheduler>,
    block_cache: Option<Arc<RuntimeBlockCache>>,
    block_size_bytes: Option<usize>,
    kv_cache: Option<Arc<ScanKvCache>>,
    kv_writer_guard: Arc<Mutex<Option<CacheWriterGuard>>>,
    io_router: Arc<RuntimeIoRouter>,
    pump: Arc<SharedIoPump>,
    sentinel_scan: Arc<Scan>,
    registrations: Registrations,
    io_limits: IoLimits,
}

impl Drop for ScanRuntime {
    fn drop(&mut self) {
        let _ = self.kv_writer_guard.lock().take();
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

    /// Optional native block-aligned [`S3FifoCache`] serving [`RuntimeIoRouter`] reads.
    #[must_use]
    pub const fn block_cache(&self) -> Option<&Arc<RuntimeBlockCache>> {
        self.block_cache.as_ref()
    }

    /// Configured block size in bytes for the native [`RuntimeIoRouter`] block cache, if enabled.
    #[must_use]
    pub const fn block_cache_block_size(&self) -> Option<usize> {
        self.block_size_bytes
    }

    /// Total block-level cache hits observed by [`RuntimeIoRouter`]'s native [`S3FifoCache`].
    #[must_use]
    pub fn block_cache_hits(&self) -> u64 {
        self.block_cache.as_ref().map_or(0, |bc| bc.stats().hits)
    }

    /// Total block-level cache misses observed by [`RuntimeIoRouter`]'s native [`S3FifoCache`].
    #[must_use]
    pub fn block_cache_misses(&self) -> u64 {
        self.block_cache.as_ref().map_or(0, |bc| bc.stats().misses)
    }

    /// Total resident bytes (`pinned + small + main`) currently held in [`RuntimeIoRouter`]'s
    /// native [`S3FifoCache`] (and accounted in [`HostMemoryAccountant`](crate::budget::HostMemoryAccountant)).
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

    /// Acquires an RAII [`RuntimeIoGuard`] keeping the shared [`SharedIoPump`] active during
    /// metadata/footer discovery even when sibling scan streams finish concurrently.
    #[must_use]
    pub fn acquire_io_guard(&self) -> RuntimeIoGuard {
        self.io_router.ensure_kv_writer_started();
        let mut lease = self.pump.acquire_lease(Arc::clone(&self.sentinel_scan));
        lease.mark_completed_cleanly();
        RuntimeIoGuard { _lease: lease }
    }

    /// Opens a [`Scan`] wired directly onto this runtime's shared [`IoScheduler`], [`SegmentBudget`],
    /// and optional [`ScanKvCache`].
    #[must_use]
    pub fn open_scan(
        &self,
        plan: Arc<Plan>,
        blueprint: Arc<Blueprint>,
        order_mode: OrderMode,
    ) -> Scan {
        self.scan_builder(plan, blueprint, order_mode).start()
    }

    /// Configures a scan with this runtime's scheduler and optional cache.
    pub fn scan_builder(
        &self,
        plan: Arc<Plan>,
        blueprint: Arc<Blueprint>,
        order_mode: OrderMode,
    ) -> ScanBuilder {
        self.io_router.ensure_kv_writer_started();
        let mut builder = Scan::builder_with_scheduler(
            plan,
            ScanRequest::new(blueprint),
            Arc::clone(&self.scheduler),
            order_mode,
        );
        if let Some(kv) = &self.kv_cache {
            builder = builder.with_kv_cache(Arc::clone(kv));
        }
        builder
    }

    /// Registers a local file onto the shared [`IoScheduler`] and `pread` [`RuntimeIoRouter`],
    /// pinning `mtime + len` into [`ObjectIdentity::version`] when reported by the OS.
    pub fn register_local_file(
        &self,
        path: impl AsRef<Path>,
        concurrency: usize,
        coalesce: Option<CoalesceConfig>,
    ) -> io::Result<(ObjectId, u64)> {
        let (lease, len) = self.install_local_file(path.as_ref(), concurrency, coalesce)?;
        Ok((lease.into_raw(), len))
    }

    fn local_file_identity(path_ref: &Path) -> io::Result<(ObjectIdentity, u64)> {
        let meta = fs::metadata(path_ref)?;
        let len = meta.len();
        let loc = format!("file://{}", path_ref.to_string_lossy());
        let identity = match meta.modified() {
            Ok(mtime) => {
                let token = match mtime.duration_since(std::time::UNIX_EPOCH) {
                    Ok(d) => format!("mtime:{}:{}:len:{len}", d.as_secs(), d.subsec_nanos()),
                    Err(pre) => {
                        let d = pre.duration();
                        format!("mtime:-{}:{}:len:{len}", d.as_secs(), d.subsec_nanos())
                    }
                };
                ObjectIdentity::versioned(loc, token)
            }
            Err(_) => ObjectIdentity::named(loc),
        };
        Ok((identity, len))
    }

    /// Registers an `ObjectStore` path onto the shared [`IoScheduler`] and [`RuntimeIoRouter`],
    /// scoping `ObjectIdentity` to the `ObjectStore` instance so distinct stores never collide
    /// while repeated registrations on the same store deduplicate cleanly.
    pub fn register_object_store_path(
        &self,
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
        size: Option<u64>,
        concurrency: usize,
        coalesce: Option<CoalesceConfig>,
    ) -> ObjectId {
        self.register_object_store_path_leased(store, path, size, concurrency, coalesce)
            .into_raw()
    }

    /// The identity [`Self::register_object_store_path`] registers `path` of `store` under:
    /// scoped to the store instance, so distinct stores never collide.
    #[must_use]
    pub fn object_store_path_identity(
        store: &Arc<dyn ObjectStore>,
        path: &ObjectPath,
    ) -> ObjectIdentity {
        ObjectIdentity::named(format!(
            "objstore@{:x}://{}",
            Arc::as_ptr(store).addr(),
            path.as_ref()
        ))
    }

    /// Registers an `ObjectStore` path with an explicit caller-supplied [`ObjectSpec`] (e.g.
    /// carrying a versioned `ObjectIdentity` ETag / generation token for cross-runtime Tier-0
    /// [`ScanKvCache`] block reuse!).
    pub fn register_object_store_with_spec(
        &self,
        spec: ObjectSpec,
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
    ) -> ObjectId {
        self.register_object_store_with_spec_leased(spec, store, path)
            .into_raw()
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
    ) -> ObjectId {
        self.register_custom_object_leased(spec, driver).into_raw()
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
        let (identity, len) = Self::local_file_identity(path)?;
        let spec = ObjectSpec::new(identity, concurrency, coalesce, Some(len));
        let lease = self.register_leased(spec, Some(len), ObjectLatencyProfile::nvme());
        self.io_router.register_local_file(lease.id, path)?;
        Ok((lease, len))
    }

    /// Registers a store path for the lifetime of its [`ObjectLease`] and any other owners.
    pub fn register_object_store_path_leased(
        &self,
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
        size: Option<u64>,
        concurrency: usize,
        coalesce: Option<CoalesceConfig>,
    ) -> ObjectLease {
        let identity = Self::object_store_path_identity(&store, &path);
        let spec = ObjectSpec::new(identity, concurrency, coalesce, size);
        self.register_object_store_with_spec_leased(spec, store, path)
    }

    /// Registers an `ObjectStore` path with an explicit [`ObjectSpec`] and returns an RAII [`ObjectLease`].
    pub fn register_object_store_with_spec_leased(
        &self,
        spec: ObjectSpec,
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
    ) -> ObjectLease {
        let size = spec.len;
        let lease = self.register_leased(spec, size, ObjectLatencyProfile::object_store());
        self.io_router
            .register_object_store_path_with_size(lease.id, store, path, size);
        lease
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
    ) -> ObjectLease {
        let known_size = spec.len;
        let default = ObjectLatencyProfile::infer_from_coalesce(spec.coalesce);
        let lease = self.register_leased(spec, known_size, default);
        self.io_router
            .register_driver_with_size(lease.id, driver, known_size);
        lease
    }

    /// Evicts all entries from the native block [`S3FifoCache`], optional page [`S3FifoCache`],
    /// and shared [`SegmentBudget`] LRU cache (shrinking all accounted bytes back to `0 B`),
    /// returning total bytes reclaimed across all caches.
    pub fn clear_caches(&self) -> usize {
        let mut reclaimed = 0usize;
        if let Some(bc) = &self.block_cache {
            reclaimed = reclaimed.saturating_add(bc.clear_reclaimed());
        }
        reclaimed.saturating_add(self.budget.clear_cache())
    }
}
