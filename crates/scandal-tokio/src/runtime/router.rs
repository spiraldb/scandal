//! Multi-driver [`RuntimeIoRouter`] multiplexing `ObjectId`s across local, memory, and cloud stores.

use std::fmt;
use std::fs::File;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use super::RuntimeBlockCache;
use bytes::Bytes;
use futures::future::BoxFuture;
use object_store::ObjectStore;
use object_store::path::Path as ObjectPath;
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use tokio::runtime::Handle as TokioHandle;
use vortex_error::{SharedVortexResult, VortexResult, vortex_err};

use crate::ObjectStoreDriver;
use crate::object_store_driver::DiscoveryReceipt;
use scandal::cache::{CacheKey, ScanKvCache};
use scandal::host::{HostIoDriver, LocalFileDriver, MemoryObjectDriver};
use scandal::io::{IoScheduler, MemoryPlacement, ObjectId, PhysicalRead, PhysicalReadResult};
use scandal::kernel::ObjectLatencyProfile;

/// Versioned blocks outlive the route that filled them. Other blocks are private
/// to one registration, even when routers share a cache and reuse an ID.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum RuntimeBlockKey {
    Versioned(CacheKey),
    Route {
        generation: u64,
        block_index: u64,
        block_size: u64,
    },
}

static NEXT_ROUTE_GENERATION: AtomicU64 = AtomicU64::new(1);

#[derive(Clone)]
struct RegisteredRoute {
    driver: Arc<dyn HostIoDriver>,
    meta: RegisteredObjectMeta,
}
#[derive(Default)]
struct RouteTable {
    active: FxHashMap<ObjectId, RegisteredRoute>,
    // A rebind can replace a shared driver that still owns an ID mapping.
    // Remember it until retirement without prolonging its lifetime.
    displaced: FxHashMap<ObjectId, Vec<Weak<dyn HostIoDriver>>>,
}
type StoreDriverTable = FxHashMap<usize, Weak<ObjectStoreDriver>>;
type BlockCacheSlot = (Arc<RuntimeBlockCache>, u64);
type KvCacheSlot = (Arc<ScanKvCache>, u64);

#[derive(Copy, Clone, Debug)]
pub(super) struct RegisteredObjectMeta {
    pub(super) is_async: bool,
    pub(super) generation: u64,
    pub(super) known_size: Option<u64>,
    pub(super) cacheable: bool,
}

/// Unified [`HostIoDriver`] multiplexer routing each [`ObjectId`] on a shared [`IoScheduler`]
/// to its backing storage driver (`LocalFileDriver`, `ObjectStoreDriver`, `MemoryObjectDriver`,
/// or a custom [`HostIoDriver`]), with optional native block-aligned [`RuntimeBlockCache`] serving.
///
/// Store-level [`ObjectStoreDriver`] instances are cached via [`Weak`] pointers so dropping the
/// last registered [`ObjectId`] for an [`ObjectStore`] immediately releases the driver and store.
pub struct RuntimeIoRouter {
    local_driver: Arc<LocalFileDriver>,
    memory_driver: Arc<MemoryObjectDriver>,
    store_drivers: RwLock<StoreDriverTable>,
    routes: RwLock<RouteTable>,
    pub(super) block_cache: Option<BlockCacheSlot>,
    pub(super) kv_cache: Option<KvCacheSlot>,
    pub(super) scheduler: Option<Weak<IoScheduler>>,
    async_route_count: AtomicUsize,
}

impl Default for RuntimeIoRouter {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for RuntimeIoRouter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RuntimeIoRouter")
            .field("registered_objects", &self.routes.read().active.len())
            .field("has_block_cache", &self.block_cache.is_some())
            .field("has_kv_cache", &self.kv_cache.is_some())
            .field("is_synchronous", &self.is_synchronous())
            .finish()
    }
}

impl RuntimeIoRouter {
    /// Creates an empty `RuntimeIoRouter` without a block cache.
    #[must_use]
    pub fn new() -> Self {
        Self::with_block_cache(None)
    }

    /// Creates a `RuntimeIoRouter` with an optional `(block_cache, block_size_bytes)`.
    #[must_use]
    pub fn with_block_cache(block_cache: Option<(Arc<RuntimeBlockCache>, usize)>) -> Self {
        Self::with_caches(block_cache, None, None)
    }

    pub(super) fn with_caches(
        block_cache: Option<(Arc<RuntimeBlockCache>, usize)>,
        kv_cache: Option<(Arc<ScanKvCache>, usize)>,
        owner: Option<&Arc<IoScheduler>>,
    ) -> Self {
        let normalized_bc = block_cache.and_then(|(cache, blk)| {
            if cache.is_disabled() {
                None
            } else {
                Some((cache, u64::try_from(blk.max(1)).unwrap_or(256 * 1024)))
            }
        });
        let normalized_kv = kv_cache.map(|(kv, blk)| {
            let eff_blk = normalized_bc.as_ref().map_or_else(
                || u64::try_from(blk.max(1)).unwrap_or(256 * 1024),
                |(_, b)| *b,
            );
            (kv, eff_blk)
        });
        Self {
            local_driver: Arc::new(
                owner.map_or_else(LocalFileDriver::new, LocalFileDriver::for_scheduler),
            ),
            memory_driver: Arc::new(
                owner.map_or_else(MemoryObjectDriver::new, MemoryObjectDriver::for_scheduler),
            ),
            store_drivers: RwLock::new(FxHashMap::default()),
            routes: RwLock::new(RouteTable::default()),
            block_cache: normalized_bc,
            kv_cache: normalized_kv,
            scheduler: owner.map(Arc::downgrade),
            async_route_count: AtomicUsize::new(0),
        }
    }

    pub(super) fn resolve_object_rtt_ns(&self, pr: &PhysicalRead) -> u64 {
        if let Some(sched) = self.scheduler.as_ref().and_then(Weak::upgrade)
            && let Some(p) = sched.latency_profile(pr.object)
            && p.rtt_ns > 0
        {
            return p.rtt_ns;
        }
        ObjectLatencyProfile::DEFAULT_OBJECT_STORE_RTT_NS
    }

    /// Number of currently routed [`ObjectId`]s.
    #[must_use]
    pub fn registered_count(&self) -> usize {
        self.routes.read().active.len()
    }

    /// Number of live [`ObjectStoreDriver`] instances currently retained via active routes.
    #[must_use]
    pub fn live_store_driver_count(&self) -> usize {
        self.store_drivers
            .read()
            .values()
            .filter(|w| w.strong_count() > 0)
            .count()
    }

    /// Shared local `pread` driver managed by this router.
    #[must_use]
    pub const fn local_driver(&self) -> &Arc<LocalFileDriver> {
        &self.local_driver
    }

    /// Shared in-memory buffer driver managed by this router.
    #[must_use]
    pub const fn memory_driver(&self) -> &Arc<MemoryObjectDriver> {
        &self.memory_driver
    }

    // Callers must validate a custom driver before installing it.
    pub(super) fn insert_route(
        &self,
        id: ObjectId,
        driver: Arc<dyn HostIoDriver>,
        known_size: Option<u64>,
        cacheable: bool,
    ) {
        let is_async = !driver.is_synchronous();
        let route = RegisteredRoute {
            driver,
            meta: RegisteredObjectMeta {
                is_async,
                generation: NEXT_ROUTE_GENERATION.fetch_add(1, Ordering::Relaxed),
                known_size,
                cacheable,
            },
        };
        let replaced = {
            let mut routes = self.routes.write();
            let prev = routes.active.insert(id, route);
            if let Some(old) = &prev
                && !Arc::ptr_eq(&old.driver, &routes.active[&id].driver)
            {
                let previous = routes.displaced.entry(id).or_default();
                let weak = Arc::downgrade(&old.driver);
                previous.retain(|driver| driver.strong_count() > 0 && !driver.ptr_eq(&weak));
                previous.push(weak);
            }
            match (prev.as_ref().is_some_and(|old| old.meta.is_async), is_async) {
                (true, false) => {
                    self.async_route_count.fetch_sub(1, Ordering::AcqRel);
                }
                (false, true) => {
                    self.async_route_count.fetch_add(1, Ordering::AcqRel);
                }
                _ => {}
            }
            prev
        };
        drop(replaced);
    }

    /// Unregisters `id` from this router and its backing driver (closing open local file descriptors,
    /// releasing memory buffers, or pruning `ObjectStore` path mappings and expired [`Weak`] store drivers).
    pub fn unregister(&self, id: ObjectId) -> bool {
        let (removed, displaced) = {
            let mut routes = self.routes.write();
            (routes.active.remove(&id), routes.displaced.remove(&id))
        };
        let Some(route) = removed else {
            return false;
        };
        if route.meta.is_async {
            self.async_route_count.fetch_sub(1, Ordering::AcqRel);
        }
        for old in displaced
            .into_iter()
            .flatten()
            .filter_map(|weak| weak.upgrade())
        {
            if !Arc::ptr_eq(&old, &route.driver) {
                old.unregister_object(id);
            }
        }
        route.driver.unregister_object(id);
        drop(route);
        if !self.store_drivers.read().is_empty() {
            self.store_drivers
                .write()
                .retain(|_, weak| weak.strong_count() > 0);
        }
        true
    }

    /// Validate the child before changing either the scheduler or the route.
    /// Routers dispatch by the same object ID and cannot be leaf transports.
    pub(super) fn validate_route(&self, driver: &dyn HostIoDriver) -> VortexResult<()> {
        if driver.type_id() == std::any::TypeId::of::<Self>() {
            return Err(vortex_err!("an I/O router cannot be a child transport"));
        }
        if let Some(owner) = self.scheduler_owner() {
            let scheduler = owner
                .upgrade()
                .ok_or_else(|| vortex_err!("I/O router scheduler expired"))?;
            driver.validate_scheduler(&scheduler)?;
        } else if driver.scheduler_owner().is_some() {
            return Err(vortex_err!(
                "standalone router cannot own a scheduler-bound driver"
            ));
        }
        Ok(())
    }

    /// Registers a custom [`HostIoDriver`] for `id`.
    pub fn register_driver(&self, id: ObjectId, driver: Arc<dyn HostIoDriver>) -> VortexResult<()> {
        self.register_driver_with_size(id, driver, None)
    }

    /// Registers a custom [`HostIoDriver`] for `id` with optional `known_size` for block caching.
    pub fn register_driver_with_size(
        &self,
        id: ObjectId,
        driver: Arc<dyn HostIoDriver>,
        known_size: Option<u64>,
    ) -> VortexResult<()> {
        self.validate_route(driver.as_ref())?;
        self.insert_route(id, driver, known_size, true);
        Ok(())
    }

    /// Opens a local file on the shared `pread` [`LocalFileDriver`] and binds it to `id`.
    pub fn register_local_file(&self, id: ObjectId, path: impl AsRef<Path>) -> io::Result<u64> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        self.register_open_file(id, Arc::new(file), len);
        Ok(len)
    }

    /// Binds an open file and its known length without reopening the path.
    pub fn register_open_file(&self, id: ObjectId, file: Arc<File>, len: u64) {
        self.local_driver.insert(id, file, len);
        let drv: Arc<dyn HostIoDriver> = Arc::clone(&self.local_driver) as Arc<dyn HostIoDriver>;
        self.insert_route(id, drv, Some(len), false);
    }

    /// Binds an in-memory `Bytes` object to `id`.
    pub fn register_memory_object(&self, id: ObjectId, data: Bytes) {
        let len = u64::try_from(data.len()).unwrap_or(0);
        self.memory_driver.insert(id, data);
        let drv: Arc<dyn HostIoDriver> = Arc::clone(&self.memory_driver) as Arc<dyn HostIoDriver>;
        self.insert_route(id, drv, Some(len), false);
    }

    /// Binds `(store, path)` to `id`, reusing one [`ObjectStoreDriver`] per live `ObjectStore` instance.
    pub fn register_object_store_path(
        &self,
        id: ObjectId,
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
    ) {
        self.register_object_store_path_with_size(id, store, path, None);
    }

    /// Binds `(store, path, size)` to `id`, enabling block-aligned [`RuntimeBlockCache`] serving.
    pub fn register_object_store_path_with_size(
        &self,
        id: ObjectId,
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
        size: Option<u64>,
    ) {
        let store_drv = self.store_driver(store);
        store_drv.register_path_with_size(id, path, size);
        self.insert_route(id, store_drv, size, true);
    }

    pub(super) fn register_discovery(
        &self,
        id: ObjectId,
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
    ) -> Arc<DiscoveryReceipt> {
        let driver = self.store_driver(store);
        let receipt = driver.register_discovery_path(id, path);
        // A probe needs the backend response itself. Never widen or cache it
        // under the temporary identity, even for an immutable manifest entry.
        self.insert_route(id, driver, None, false);
        receipt
    }

    fn store_driver(&self, store: Arc<dyn ObjectStore>) -> Arc<ObjectStoreDriver> {
        let store_key = Arc::as_ptr(&store).addr();
        {
            let fast = self
                .store_drivers
                .read()
                .get(&store_key)
                .and_then(Weak::upgrade);
            match fast {
                Some(existing) => existing,
                None => {
                    let mut map = self.store_drivers.write();
                    map.retain(|_, weak| weak.strong_count() > 0);
                    if let Some(existing) = map.get(&store_key).and_then(Weak::upgrade) {
                        existing
                    } else {
                        let rt_handle = TokioHandle::try_current().ok();
                        let created =
                            Arc::new(ObjectStoreDriver::routed(Arc::clone(&store), rt_handle));
                        map.insert(store_key, Arc::downgrade(&created));
                        created
                    }
                }
            }
        }
    }

    fn lookup_route(&self, id: ObjectId) -> Option<RegisteredRoute> {
        self.routes.read().active.get(&id).cloned()
    }
}

impl HostIoDriver for RuntimeIoRouter {
    fn scheduler_owner(&self) -> Option<&Weak<IoScheduler>> {
        self.scheduler.as_ref()
    }

    fn is_synchronous(&self) -> bool {
        self.async_route_count.load(Ordering::Acquire) == 0
    }

    fn supports_inline_reads(&self) -> bool {
        // Pure remote storage without an L1 has nothing to try inline.
        let remote = self.async_route_count.load(Ordering::Acquire);
        remote == 0 || self.block_cache.is_some() || self.routes.read().active.len() > remote
    }

    fn unregister_object(&self, id: ObjectId) {
        let _ = self.unregister(id);
    }

    fn execute_read_sync(
        &self,
        pr: PhysicalRead,
    ) -> Option<SharedVortexResult<PhysicalReadResult>> {
        let obj = pr.object;
        let Some(RegisteredRoute {
            driver: drv, meta, ..
        }) = self.lookup_route(obj)
        else {
            return Some(Err(Arc::new(vortex_err!(
                "RuntimeIoRouter missing driver for {:?}",
                obj
            ))));
        };
        let drv_is_sync = !meta.is_async;
        if pr.placement == MemoryPlacement::Host
            && meta.cacheable
            && let Some((cache, block_size)) = &self.block_cache
        {
            return self.execute_cached_sync(&drv, cache, *block_size, meta, pr);
        }
        if drv_is_sync {
            drv.execute_read_sync(pr)
        } else {
            None
        }
    }

    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
        self.execute_read_with_scheduler(pr, None)
    }

    fn execute_read_with_scheduler<'a>(
        &'a self,
        pr: PhysicalRead,
        scheduler: Option<&'a IoScheduler>,
    ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
        if let Some(scheduler) = scheduler
            && let Err(error) = self.validate_scheduler(scheduler)
        {
            return Box::pin(async move { Err(Arc::new(error)) });
        }
        let obj = pr.object;
        let Some(RegisteredRoute {
            driver: drv, meta, ..
        }) = self.lookup_route(obj)
        else {
            return Box::pin(async move {
                Err(Arc::new(vortex_err!(
                    "RuntimeIoRouter missing driver for {:?}",
                    obj
                )))
            });
        };
        if pr.placement == MemoryPlacement::Host
            && (self.block_cache.is_some() || (meta.is_async && self.kv_cache.is_some()))
            && meta.cacheable
        {
            let l1_cache = self.block_cache.as_ref().map(|(c, _)| Arc::clone(c));
            let block_size = self
                .block_cache
                .as_ref()
                .map(|(_, b)| *b)
                .or_else(|| self.kv_cache.as_ref().map(|(_, b)| *b))
                .unwrap_or(256 * 1024);
            return self.execute_cached_async(drv, l1_cache, block_size, meta, pr, scheduler);
        }
        Box::pin(async move { drv.execute_read_with_scheduler(pr, scheduler).await })
    }
}
