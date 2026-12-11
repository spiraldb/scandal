//! Multi-driver [`RuntimeIoRouter`] multiplexing `ObjectId`s across local, memory, and cloud stores.

use std::fmt;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use object_store::ObjectStore;
use object_store::path::Path as ObjectPath;
use parking_lot::{Mutex, RwLock};
use rustc_hash::FxHashMap;
use tokio::runtime::Handle as TokioHandle;
use vortex_buffer::ByteBuffer;
use vortex_error::{SharedVortexResult, vortex_err};

use crate::ObjectStoreDriver;
use scandal::budget::S3FifoCache;
use scandal::cache::{CacheWriterGuard, ScanKvCache};
use scandal::host::{HostIoDriver, LocalFileDriver, MemoryObjectDriver};
use scandal::io::{IoScheduler, MemoryPlacement, ObjectId, PhysicalRead, ReadResult};
use scandal::kernel::ObjectLatencyProfile;

/// Block-aligned [`S3FifoCache`] keyed by `(ObjectId, block_idx)` storing detached [`ByteBuffer`] blocks.
pub type RuntimeBlockCache = S3FifoCache<(ObjectId, u64), ByteBuffer>;

type RegisteredRoute = (Arc<dyn HostIoDriver>, bool);
type RouteTable = FxHashMap<ObjectId, RegisteredRoute>;
type StoreDriverTable = FxHashMap<usize, Weak<ObjectStoreDriver>>;
type BlockCacheSlot = (Arc<RuntimeBlockCache>, u64);
type KvCacheSlot = (Arc<ScanKvCache>, u64);

#[derive(Copy, Clone, Debug)]
pub(super) struct RegisteredObjectMeta {
    pub(super) known_size: Option<u64>,
    pub(super) cacheable: bool,
}

/// Unified [`HostIoDriver`] multiplexer routing each [`ObjectId`] on a shared [`IoScheduler`]
/// to its backing storage driver (`LocalFileDriver`, `ObjectStoreDriver`, `MemoryObjectDriver`,
/// or a custom [`HostIoDriver`]), with optional native block-aligned [`S3FifoCache`] serving.
///
/// Store-level [`ObjectStoreDriver`] instances are cached via [`Weak`] pointers so dropping the
/// last registered [`ObjectId`] for an [`ObjectStore`] immediately releases the driver and store.
pub struct RuntimeIoRouter {
    local_driver: Arc<LocalFileDriver>,
    memory_driver: Arc<MemoryObjectDriver>,
    store_drivers: RwLock<StoreDriverTable>,
    routes: RwLock<RouteTable>,
    object_meta: RwLock<FxHashMap<ObjectId, RegisteredObjectMeta>>,
    pub(super) block_cache: Option<BlockCacheSlot>,
    pub(super) kv_cache: Option<KvCacheSlot>,
    scheduler: Weak<IoScheduler>,
    writer_guard: Option<Arc<Mutex<Option<CacheWriterGuard>>>>,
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
            .field("registered_objects", &self.routes.read().len())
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
        Self::with_caches(block_cache, None, Weak::new(), None)
    }

    pub(super) fn with_caches(
        block_cache: Option<(Arc<RuntimeBlockCache>, usize)>,
        kv_cache: Option<(Arc<ScanKvCache>, usize)>,
        scheduler: Weak<IoScheduler>,
        writer_guard: Option<Arc<Mutex<Option<CacheWriterGuard>>>>,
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
            local_driver: Arc::new(LocalFileDriver::new()),
            memory_driver: Arc::new(MemoryObjectDriver::new()),
            store_drivers: RwLock::new(FxHashMap::default()),
            routes: RwLock::new(FxHashMap::default()),
            object_meta: RwLock::new(FxHashMap::default()),
            block_cache: normalized_bc,
            kv_cache: normalized_kv,
            scheduler,
            writer_guard,
            async_route_count: AtomicUsize::new(0),
        }
    }

    pub(super) fn ensure_kv_writer_started(&self) {
        let Some((kv, _)) = &self.kv_cache else {
            return;
        };
        let Some(guard_slot) = &self.writer_guard else {
            return;
        };
        if guard_slot.lock().is_some() {
            return;
        }
        if let Ok(handle) = TokioHandle::try_current() {
            let mut lock = guard_slot.lock();
            if lock.is_none() {
                *lock = Some(kv.spawn_scoped_background_writer(&handle));
            }
        }
    }

    pub(super) fn resolve_object_rtt_ns(&self, pr: &PhysicalRead, drv_is_sync: bool) -> u64 {
        if let Some(p) = pr.identity.decode_latency_hint()
            && p.rtt_ns > 0
        {
            return p.rtt_ns;
        }
        if let Some(sched) = self.scheduler.upgrade()
            && let Some(p) = sched.latency_profile(pr.object)
            && p.rtt_ns > 0
        {
            return p.rtt_ns;
        }
        if drv_is_sync {
            0
        } else {
            ObjectLatencyProfile::DEFAULT_OBJECT_STORE_RTT_NS
        }
    }

    /// Number of currently routed [`ObjectId`]s.
    #[must_use]
    pub fn registered_count(&self) -> usize {
        self.routes.read().len()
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

    fn insert_route(
        &self,
        id: ObjectId,
        driver: Arc<dyn HostIoDriver>,
        meta: RegisteredObjectMeta,
    ) {
        let is_async = !driver.is_synchronous();
        self.object_meta.write().insert(id, meta);
        let replaced = {
            let mut routes = self.routes.write();
            let prev = routes.insert(id, (driver, is_async));
            match (&prev, is_async) {
                (Some((_, true)), false) => {
                    self.async_route_count.fetch_sub(1, Ordering::AcqRel);
                }
                (None | Some((_, false)), true) => {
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
        let _ = self.object_meta.write().remove(&id);
        let removed = self.routes.write().remove(&id);
        let Some((drv, was_async)) = removed else {
            return false;
        };
        if was_async {
            self.async_route_count.fetch_sub(1, Ordering::AcqRel);
        }
        drv.unregister_object(id);
        drop(drv);
        if !self.store_drivers.read().is_empty() {
            self.store_drivers
                .write()
                .retain(|_, weak| weak.strong_count() > 0);
        }
        true
    }

    /// Registers a custom [`HostIoDriver`] for `id`.
    pub fn register_driver(&self, id: ObjectId, driver: Arc<dyn HostIoDriver>) {
        self.register_driver_with_size(id, driver, None);
    }

    /// Registers a custom [`HostIoDriver`] for `id` with optional `known_size` for block caching.
    pub fn register_driver_with_size(
        &self,
        id: ObjectId,
        driver: Arc<dyn HostIoDriver>,
        known_size: Option<u64>,
    ) {
        self.insert_route(
            id,
            driver,
            RegisteredObjectMeta {
                known_size,
                cacheable: true,
            },
        );
    }

    /// Opens a local file on the shared `pread` [`LocalFileDriver`] and binds it to `id`.
    pub fn register_local_file(&self, id: ObjectId, path: impl AsRef<Path>) -> io::Result<u64> {
        let len = self.local_driver.register_file(id, path)?;
        let drv: Arc<dyn HostIoDriver> = Arc::clone(&self.local_driver) as Arc<dyn HostIoDriver>;
        self.insert_route(
            id,
            drv,
            RegisteredObjectMeta {
                known_size: Some(len),
                cacheable: false,
            },
        );
        Ok(len)
    }

    /// Binds an in-memory `Bytes` object to `id`.
    pub fn register_memory_object(&self, id: ObjectId, data: Bytes) {
        let len = u64::try_from(data.len()).unwrap_or(0);
        self.memory_driver.insert(id, data);
        let drv: Arc<dyn HostIoDriver> = Arc::clone(&self.memory_driver) as Arc<dyn HostIoDriver>;
        self.insert_route(
            id,
            drv,
            RegisteredObjectMeta {
                known_size: Some(len),
                cacheable: false,
            },
        );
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

    /// Binds `(store, path, size)` to `id`, enabling block-aligned [`S3FifoCache`] serving.
    pub fn register_object_store_path_with_size(
        &self,
        id: ObjectId,
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
        size: Option<u64>,
    ) {
        let store_key = Arc::as_ptr(&store).addr();
        let store_drv = {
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
                            Arc::new(ObjectStoreDriver::new(Arc::clone(&store), rt_handle));
                        map.insert(store_key, Arc::downgrade(&created));
                        created
                    }
                }
            }
        };
        store_drv.register_path(id, path);
        let drv: Arc<dyn HostIoDriver> = store_drv;
        self.insert_route(
            id,
            drv,
            RegisteredObjectMeta {
                known_size: size,
                cacheable: true,
            },
        );
    }

    pub(super) fn lookup_driver(&self, id: ObjectId) -> Option<Arc<dyn HostIoDriver>> {
        self.routes.read().get(&id).map(|(drv, _)| Arc::clone(drv))
    }

    pub(super) fn lookup_meta(&self, id: ObjectId) -> Option<RegisteredObjectMeta> {
        self.object_meta.read().get(&id).copied()
    }

    pub(super) fn record_known_size(&self, id: ObjectId, total_size: u64) {
        if let Some(entry) = self.object_meta.write().get_mut(&id)
            && entry.known_size.is_none()
        {
            entry.known_size = Some(total_size);
        }
    }
}

impl HostIoDriver for RuntimeIoRouter {
    fn is_synchronous(&self) -> bool {
        self.async_route_count.load(Ordering::Acquire) == 0
    }

    fn unregister_object(&self, id: ObjectId) {
        let _ = self.unregister(id);
    }

    fn execute_read_sync(&self, pr: PhysicalRead) -> Option<SharedVortexResult<ReadResult>> {
        let obj = pr.object;
        let Some(drv) = self.lookup_driver(obj) else {
            return Some(Err(Arc::new(vortex_err!(
                "RuntimeIoRouter missing driver for {:?}",
                obj
            ))));
        };
        let drv_is_sync = drv.is_synchronous();
        if pr.placement == MemoryPlacement::Host
            && let Some(meta) = self.lookup_meta(obj)
            && meta.cacheable
        {
            if let Some((cache, block_size)) = &self.block_cache {
                return self.execute_cached_sync(&drv, drv_is_sync, cache, *block_size, meta, pr);
            }
            if self.kv_cache.is_some() && !drv_is_sync {
                return None;
            }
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
    ) -> BoxFuture<'a, SharedVortexResult<ReadResult>> {
        self.ensure_kv_writer_started();
        let obj = pr.object;
        let Some(drv) = self.lookup_driver(obj) else {
            return Box::pin(async move {
                Err(Arc::new(vortex_err!(
                    "RuntimeIoRouter missing driver for {:?}",
                    obj
                )))
            });
        };
        if pr.placement == MemoryPlacement::Host
            && (self.block_cache.is_some() || self.kv_cache.is_some())
            && let Some(meta) = self.lookup_meta(obj)
            && meta.cacheable
        {
            let l1_cache = self.block_cache.as_ref().map(|(c, _)| Arc::clone(c));
            let block_size = self
                .block_cache
                .as_ref()
                .map(|(_, b)| *b)
                .or_else(|| self.kv_cache.as_ref().map(|(_, b)| *b))
                .unwrap_or(256 * 1024);
            return self.execute_cached_async(drv, l1_cache, block_size, meta, pr);
        }
        Box::pin(async move { drv.execute_read(pr).await })
    }

    fn drive_sync(&self, scheduler: &IoScheduler, max_batch: usize) -> usize {
        let mut reads = Vec::new();
        scheduler.take_reads(max_batch, &mut reads);
        let count = reads.len();
        for pr in reads {
            let id = pr.id;
            let res = match self.execute_read_sync(pr) {
                Some(r) => r,
                None => Err(Arc::new(vortex_err!(
                    "Cannot drive async ObjectStore read via synchronous drive_sync without pump"
                ))),
            };
            scheduler.complete(id, res);
        }
        count
    }

    fn drive_async<'a>(
        &'a self,
        scheduler: &'a Arc<IoScheduler>,
        max_batch: usize,
    ) -> BoxFuture<'a, usize> {
        Box::pin(async move {
            let mut reads = Vec::new();
            scheduler.take_reads(max_batch, &mut reads);
            let count = reads.len();
            if count == 0 {
                return 0;
            }
            let mut futs: FuturesUnordered<_> = reads
                .into_iter()
                .map(|pr| {
                    let id = pr.id;
                    async move { (id, self.execute_read(pr).await) }
                })
                .collect();
            while let Some((id, res)) = futs.next().await {
                scheduler.complete(id, res);
            }
            count
        })
    }
}
