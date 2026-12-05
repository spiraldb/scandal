//! Process-wide shareable [`ScandalRuntime`] coordinating [`SegmentBudget`], [`IoScheduler`],
//! [`S3FifoCache`], and multi-table [`RuntimeIoRouter`] / [`SharedIoPump`] across concurrent scans.

use std::fmt;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use object_store::ObjectStore;
use object_store::path::Path as ObjectPath;
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_buffer::{Alignment, ByteBuffer, ByteBufferMut};
use vortex_error::{SharedVortexResult, vortex_err};

use crate::budget::{
    CacheTier, HostMemoryAccountant, PinnedKind, S3FifoCache, S3FifoStats, SegmentBudget,
};
use crate::compile::Blueprint;
use crate::host::shared_pump::PartitionLease;
use crate::host::{
    HostIoDriver, IoPumpMode, LocalFileDriver, MemoryObjectDriver, ObjectStoreDriver, SharedIoPump,
};
use crate::io::{
    ByteRead, CoalesceConfig, IoLimits, IoScheduler, MemoryPlacement, ObjectId, ObjectIdentity,
    ObjectSpec, PhysicalRead, ReadResult, ReadTarget,
};
use crate::plan::Plan;
use crate::scan::{OrderMode, Scan};

/// Default process-wide `SegmentBudget` capacity when none is specified (`256 MiB`).
pub const DEFAULT_RUNTIME_BUDGET_BYTES: usize = 256 * 1024 * 1024;

/// Default `S3FifoCache` data queue capacity (`16 MiB`).
pub const DEFAULT_RUNTIME_PAGE_CACHE_DATA_BYTES: usize = 16 * 1024 * 1024;

/// Default `S3FifoCache` pinned metadata/dictionary tier capacity (`4 MiB`).
pub const DEFAULT_RUNTIME_PAGE_CACHE_PINNED_BYTES: usize = 4 * 1024 * 1024;

/// Default fixed block size (`256 KiB`) for [`ScandalRuntimeBuilder::with_block_cache`].
pub const DEFAULT_RUNTIME_BLOCK_CACHE_BLOCK_BYTES: usize = 256 * 1024;

/// Block-aligned [`S3FifoCache`] keyed by `(ObjectId, block_idx)` storing detached [`ByteBuffer`] blocks.
pub type RuntimeBlockCache = S3FifoCache<(ObjectId, u64), ByteBuffer>;

#[derive(Copy, Clone, Debug)]
struct RegisteredObjectMeta {
    known_size: Option<u64>,
    cacheable: bool,
}

#[derive(Clone, Debug)]
struct BlockCacheConfig {
    data_cap_bytes: usize,
    pinned_cap_bytes: usize,
    block_size_bytes: usize,
}

/// Unified [`HostIoDriver`] multiplexer routing each [`ObjectId`] on a shared [`IoScheduler`]
/// to its backing storage driver (`LocalFileDriver`, `ObjectStoreDriver`, `MemoryObjectDriver`,
/// or a custom [`HostIoDriver`]), with optional native block-aligned [`S3FifoCache`] serving.
pub struct RuntimeIoRouter {
    local_driver: Arc<LocalFileDriver>,
    memory_driver: Arc<MemoryObjectDriver>,
    store_drivers: RwLock<FxHashMap<usize, Arc<ObjectStoreDriver>>>,
    routes: RwLock<FxHashMap<ObjectId, Arc<dyn HostIoDriver>>>,
    object_meta: RwLock<FxHashMap<ObjectId, RegisteredObjectMeta>>,
    block_cache: Option<(Arc<RuntimeBlockCache>, u64)>,
    has_async_drivers: AtomicBool,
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
        let normalized = block_cache.and_then(|(cache, blk)| {
            if cache.is_disabled() {
                None
            } else {
                Some((cache, u64::try_from(blk.max(1)).unwrap_or(256 * 1024)))
            }
        });
        Self {
            local_driver: Arc::new(LocalFileDriver::new()),
            memory_driver: Arc::new(MemoryObjectDriver::new()),
            store_drivers: RwLock::new(FxHashMap::default()),
            routes: RwLock::new(FxHashMap::default()),
            object_meta: RwLock::new(FxHashMap::default()),
            block_cache: normalized,
            has_async_drivers: AtomicBool::new(false),
        }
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
        if !driver.is_synchronous() {
            self.has_async_drivers.store(true, Ordering::Release);
        }
        self.object_meta.write().insert(
            id,
            RegisteredObjectMeta {
                known_size,
                cacheable: true,
            },
        );
        self.routes.write().insert(id, driver);
    }

    /// Opens a local file on the shared `pread` [`LocalFileDriver`] and binds it to `id`.
    pub fn register_local_file(
        &self,
        id: ObjectId,
        path: impl AsRef<Path>,
    ) -> std::io::Result<u64> {
        let len = self.local_driver.register_file(id, path)?;
        let drv: Arc<dyn HostIoDriver> = Arc::clone(&self.local_driver) as Arc<dyn HostIoDriver>;
        self.object_meta.write().insert(
            id,
            RegisteredObjectMeta {
                known_size: Some(len),
                cacheable: false,
            },
        );
        self.routes.write().insert(id, drv);
        Ok(len)
    }

    /// Binds an in-memory `Bytes` object to `id`.
    pub fn register_memory_object(&self, id: ObjectId, data: Bytes) {
        let len = u64::try_from(data.len()).unwrap_or(0);
        self.memory_driver.insert(id, data);
        let drv: Arc<dyn HostIoDriver> = Arc::clone(&self.memory_driver) as Arc<dyn HostIoDriver>;
        self.object_meta.write().insert(
            id,
            RegisteredObjectMeta {
                known_size: Some(len),
                cacheable: false,
            },
        );
        self.routes.write().insert(id, drv);
    }

    /// Binds `(store, path)` to `id`, reusing one [`ObjectStoreDriver`] per `ObjectStore` instance.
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
        self.has_async_drivers.store(true, Ordering::Release);
        let store_key = Arc::as_ptr(&store).addr();
        let store_drv = {
            if let Some(existing) = self.store_drivers.read().get(&store_key) {
                Arc::clone(existing)
            } else {
                let mut map = self.store_drivers.write();
                Arc::clone(map.entry(store_key).or_insert_with(|| {
                    let rt_handle = tokio::runtime::Handle::try_current().ok();
                    Arc::new(ObjectStoreDriver::new(Arc::clone(&store), rt_handle))
                }))
            }
        };
        store_drv.register_path(id, path);
        let drv: Arc<dyn HostIoDriver> = store_drv;
        self.object_meta.write().insert(
            id,
            RegisteredObjectMeta {
                known_size: size,
                cacheable: true,
            },
        );
        self.routes.write().insert(id, drv);
    }

    fn lookup_driver(&self, id: ObjectId) -> Option<Arc<dyn HostIoDriver>> {
        self.routes.read().get(&id).cloned()
    }

    fn lookup_meta(&self, id: ObjectId) -> Option<RegisteredObjectMeta> {
        self.object_meta.read().get(&id).copied()
    }

    fn record_known_size(&self, id: ObjectId, total_size: u64) {
        if let Some(entry) = self.object_meta.write().get_mut(&id)
            && entry.known_size.is_none()
        {
            entry.known_size = Some(total_size);
        }
    }
}

fn assemble_cached_blocks(
    blocks: Vec<Option<ByteBuffer>>,
    b_first: u64,
    block_size: u64,
    req_range: Range<u64>,
    req_alignment: Alignment,
    effective_size: Option<u64>,
) -> SharedVortexResult<ReadResult> {
    if b_first * block_size <= req_range.start && blocks.len() == 1 {
        let Some(ref blk) = blocks[0] else {
            return Err(Arc::new(vortex_err!(
                "RuntimeIoRouter missing single cached block"
            )));
        };
        let base = b_first * block_size;
        let rel_s = usize::try_from(req_range.start - base)
            .unwrap_or(0)
            .min(blk.len());
        let rel_e = usize::try_from(req_range.end - base)
            .unwrap_or(0)
            .min(blk.len());
        let out_buf = blk.slice(rel_s..rel_e).aligned(req_alignment);
        return Ok(ReadResult::new(
            BufferHandle::new_host(out_buf),
            effective_size,
        ));
    }

    let total_len = usize::try_from(req_range.end.saturating_sub(req_range.start)).unwrap_or(0);
    let mut out = ByteBufferMut::with_capacity_aligned(total_len, req_alignment);
    for (idx, blk_opt) in blocks.into_iter().enumerate() {
        let b = b_first + (idx as u64);
        let Some(blk) = blk_opt else {
            return Err(Arc::new(vortex_err!(
                "RuntimeIoRouter missing cached block {b}"
            )));
        };
        let blk_start = b * block_size;
        let blk_end = blk_start.saturating_add(u64::try_from(blk.len()).unwrap_or(0));
        let copy_s = req_range.start.max(blk_start);
        let copy_e = req_range.end.min(blk_end);
        if copy_s < copy_e {
            let s = usize::try_from(copy_s - blk_start).unwrap_or(0);
            let e = usize::try_from(copy_e - blk_start).unwrap_or(0);
            out.extend_from_slice(&blk.as_slice()[s..e]);
        }
    }
    Ok(ReadResult::new(
        BufferHandle::new_host(out.freeze()),
        effective_size,
    ))
}

fn should_cache_block(
    blk_buf: &ByteBuffer,
    b: u64,
    block_size: u64,
    eff_size: Option<u64>,
) -> bool {
    if blk_buf.is_empty() {
        return false;
    }
    let actual = u64::try_from(blk_buf.len()).unwrap_or(0);
    match eff_size {
        Some(sz) => {
            let blk_start = b * block_size;
            let expected = ((b + 1) * block_size).min(sz).saturating_sub(blk_start);
            actual == expected && expected > 0
        }
        None => actual == block_size,
    }
}

impl HostIoDriver for RuntimeIoRouter {
    fn is_synchronous(&self) -> bool {
        !self.has_async_drivers.load(Ordering::Acquire)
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
            && let Some((ref cache, block_size)) = self.block_cache
            && let Some(meta) = self.lookup_meta(obj)
            && meta.cacheable
        {
            let req_alignment = pr.read.alignment();
            let req_range_opt = match pr.read {
                ByteRead::Range { offset, len, .. } => {
                    let raw_end = offset.saturating_add(u64::from(len));
                    let end = meta.known_size.map_or(raw_end, |sz| raw_end.min(sz));
                    Some(offset.min(end)..end)
                }
                ByteRead::Suffix { len } => meta
                    .known_size
                    .map(|sz| sz.saturating_sub(u64::from(len))..sz),
            };
            let Some(req_range) = req_range_opt else {
                return if drv_is_sync {
                    drv.execute_read_sync(pr)
                } else {
                    None
                };
            };
            if req_range.start >= req_range.end {
                return Some(Ok(ReadResult::new(
                    BufferHandle::new_host(ByteBuffer::empty().aligned(req_alignment)),
                    meta.known_size,
                )));
            }
            let b_first = req_range.start / block_size;
            let b_last = (req_range.end - 1) / block_size;
            let block_count = usize::try_from(b_last - b_first + 1).unwrap_or(0);

            if !drv_is_sync {
                // Async driver (`ObjectStoreDriver`, etc.): probe non-mutatingly first so cold/partial
                // misses return `None` immediately without double-counting `misses` or `hits` when
                // `SharedIoPump` dispatches `execute_read`.
                if !(b_first..=b_last).all(|b| cache.contains(&(obj, b))) {
                    return None;
                }
                let mut blocks: Vec<Option<ByteBuffer>> = Vec::with_capacity(block_count);
                for b in b_first..=b_last {
                    let hit = cache.get_if_present(&(obj, b))?;
                    blocks.push(Some(hit));
                }
                return Some(assemble_cached_blocks(
                    blocks,
                    b_first,
                    block_size,
                    req_range,
                    req_alignment,
                    meta.known_size,
                ));
            }

            let mut blocks: Vec<Option<ByteBuffer>> = Vec::with_capacity(block_count);
            let mut first_miss: Option<u64> = None;
            let mut last_miss: Option<u64> = None;
            for b in b_first..=b_last {
                if let Some(hit) = cache.get(&(obj, b)) {
                    blocks.push(Some(hit));
                } else {
                    if first_miss.is_none() {
                        first_miss = Some(b);
                    }
                    last_miss = Some(b);
                    blocks.push(None);
                }
            }
            if first_miss.is_none() {
                return Some(assemble_cached_blocks(
                    blocks,
                    b_first,
                    block_size,
                    req_range,
                    req_alignment,
                    meta.known_size,
                ));
            }
            if let (Some(m_first), Some(m_last)) = (first_miss, last_miss) {
                let fetch_start = m_first * block_size;
                let fetch_end = match meta.known_size {
                    Some(sz) => ((m_last + 1) * block_size).min(sz),
                    None => ((m_last + 1) * block_size).max(req_range.end),
                };
                if let Ok(fetch_len) = u32::try_from(fetch_end.saturating_sub(fetch_start)) {
                    let mut fetch_pr = pr;
                    fetch_pr.read =
                        ByteRead::range_aligned(fetch_start, fetch_len, Alignment::new(1));
                    let res = drv.execute_read_sync(fetch_pr)?;
                    return Some(res.and_then(|fetched_res| {
                        let eff_size = meta.known_size.or(fetched_res.object_len);
                        if meta.known_size.is_none()
                            && let Some(sz) = eff_size
                        {
                            self.record_known_size(obj, sz);
                        }
                        let fetched_buf = fetched_res.bytes.as_host();
                        let actual_len = u64::try_from(fetched_buf.len()).unwrap_or(0);
                        let tail_block = eff_size.map(|sz| sz.saturating_sub(1) / block_size);
                        for b in m_first..=m_last {
                            let slot = usize::try_from(b - b_first).unwrap_or(0);
                            if blocks[slot].is_some() {
                                continue;
                            }
                            let blk_start = b * block_size;
                            let rel_s = blk_start.saturating_sub(fetch_start);
                            let blk_buf = if rel_s >= actual_len {
                                ByteBuffer::empty()
                            } else {
                                let rel_e = (rel_s + block_size).min(actual_len);
                                let s = usize::try_from(rel_s).unwrap_or(0);
                                let e = usize::try_from(rel_e).unwrap_or(0);
                                if fetched_buf.len() > (e - s).saturating_mul(2) {
                                    ByteBuffer::copy_from(&fetched_buf.as_slice()[s..e])
                                } else {
                                    fetched_buf.slice(s..e)
                                }
                            };
                            if should_cache_block(&blk_buf, b, block_size, eff_size) {
                                let tier = if eff_size.is_some_and(|sz| sz <= block_size)
                                    || tail_block == Some(b)
                                {
                                    CacheTier::Pinned(PinnedKind::Footer)
                                } else {
                                    CacheTier::Data
                                };
                                let _ =
                                    cache.insert((obj, b), blk_buf.clone(), blk_buf.len(), tier);
                            }
                            blocks[slot] = Some(blk_buf);
                        }
                        assemble_cached_blocks(
                            blocks,
                            b_first,
                            block_size,
                            req_range,
                            req_alignment,
                            eff_size,
                        )
                    }));
                }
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
            && let Some((ref cache, block_size)) = self.block_cache
            && let Some(meta) = self.lookup_meta(obj)
            && meta.cacheable
        {
            let cache = Arc::clone(cache);
            return Box::pin(async move {
                let req_alignment = pr.read.alignment();
                let req_range_opt = match pr.read {
                    ByteRead::Range { offset, len, .. } => {
                        let raw_end = offset.saturating_add(u64::from(len));
                        let end = meta.known_size.map_or(raw_end, |sz| raw_end.min(sz));
                        Some(offset.min(end)..end)
                    }
                    ByteRead::Suffix { len } => meta
                        .known_size
                        .map(|sz| sz.saturating_sub(u64::from(len))..sz),
                };

                let Some(req_range) = req_range_opt else {
                    let res = drv.execute_read(pr.clone()).await?;
                    if let Some(sz) = res.object_len {
                        self.record_known_size(obj, sz);
                        if let ByteRead::Suffix { len } = pr.read {
                            let start = sz.saturating_sub(u64::from(len));
                            let host = res.bytes.as_host();
                            let actual_len = u64::try_from(host.len()).unwrap_or(0);
                            if start.saturating_add(actual_len) == sz && actual_len > 0 {
                                let b_first = start.div_ceil(block_size);
                                let tail_b = sz.saturating_sub(1) / block_size;
                                for b in b_first..=tail_b {
                                    let blk_s = b * block_size;
                                    if blk_s < start {
                                        continue;
                                    }
                                    let blk_e = ((b + 1) * block_size).min(sz);
                                    let s = usize::try_from(blk_s - start).unwrap_or(0);
                                    let e =
                                        usize::try_from(blk_e - start).unwrap_or(0).min(host.len());
                                    if s < e {
                                        let blk_buf = if host.len() > (e - s).saturating_mul(2) {
                                            ByteBuffer::copy_from(&host.as_slice()[s..e])
                                        } else {
                                            host.slice(s..e)
                                        };
                                        let tier = if sz <= block_size || b == tail_b {
                                            CacheTier::Pinned(PinnedKind::Footer)
                                        } else {
                                            CacheTier::Data
                                        };
                                        let _ = cache.insert(
                                            (obj, b),
                                            blk_buf.clone(),
                                            blk_buf.len(),
                                            tier,
                                        );
                                    }
                                }
                            }
                        }
                    }
                    return Ok(res);
                };

                if req_range.start >= req_range.end {
                    return Ok(ReadResult::new(
                        BufferHandle::new_host(ByteBuffer::empty().aligned(req_alignment)),
                        meta.known_size,
                    ));
                }

                let b_first = req_range.start / block_size;
                let b_last = (req_range.end - 1) / block_size;
                let block_count = usize::try_from(b_last - b_first + 1).unwrap_or(0);
                let mut blocks: Vec<Option<ByteBuffer>> = Vec::with_capacity(block_count);
                let mut first_miss: Option<u64> = None;
                let mut last_miss: Option<u64> = None;

                for b in b_first..=b_last {
                    if let Some(hit) = cache.get(&(obj, b)) {
                        blocks.push(Some(hit));
                    } else {
                        if first_miss.is_none() {
                            first_miss = Some(b);
                        }
                        last_miss = Some(b);
                        blocks.push(None);
                    }
                }

                let mut effective_size = meta.known_size;
                if let (Some(m_first), Some(m_last)) = (first_miss, last_miss) {
                    let fetch_start = m_first * block_size;
                    let fetch_end = match meta.known_size {
                        Some(sz) => ((m_last + 1) * block_size).min(sz),
                        None => ((m_last + 1) * block_size).max(req_range.end),
                    };
                    let Ok(fetch_len) = u32::try_from(fetch_end.saturating_sub(fetch_start)) else {
                        return drv.execute_read(pr).await;
                    };
                    let mut fetch_pr = pr.clone();
                    fetch_pr.read =
                        ByteRead::range_aligned(fetch_start, fetch_len, Alignment::new(1));
                    let fetched_res = drv.execute_read(fetch_pr).await?;
                    if effective_size.is_none()
                        && let Some(sz) = fetched_res.object_len
                    {
                        effective_size = Some(sz);
                        self.record_known_size(obj, sz);
                    }

                    let fetched_buf = fetched_res.bytes.as_host();
                    let actual_len = u64::try_from(fetched_buf.len()).unwrap_or(0);
                    let tail_block = effective_size.map(|sz| sz.saturating_sub(1) / block_size);

                    for b in m_first..=m_last {
                        let slot = usize::try_from(b - b_first).unwrap_or(0);
                        if blocks[slot].is_some() {
                            continue;
                        }
                        let blk_start = b * block_size;
                        let rel_s = blk_start.saturating_sub(fetch_start);
                        let blk_buf = if rel_s >= actual_len {
                            ByteBuffer::empty()
                        } else {
                            let rel_e = (rel_s + block_size).min(actual_len);
                            let s = usize::try_from(rel_s).unwrap_or(0);
                            let e = usize::try_from(rel_e).unwrap_or(0);
                            if fetched_buf.len() > (e - s).saturating_mul(2) {
                                ByteBuffer::copy_from(&fetched_buf.as_slice()[s..e])
                            } else {
                                fetched_buf.slice(s..e)
                            }
                        };
                        if should_cache_block(&blk_buf, b, block_size, effective_size) {
                            let tier = if effective_size.is_some_and(|sz| sz <= block_size)
                                || tail_block == Some(b)
                            {
                                CacheTier::Pinned(PinnedKind::Footer)
                            } else {
                                CacheTier::Data
                            };
                            let _ = cache.insert((obj, b), blk_buf.clone(), blk_buf.len(), tier);
                        }
                        blocks[slot] = Some(blk_buf);
                    }
                }

                assemble_cached_blocks(
                    blocks,
                    b_first,
                    block_size,
                    req_range,
                    req_alignment,
                    effective_size,
                )
            });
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

/// RAII activity guard keeping [`ScandalRuntime`]'s shared [`SharedIoPump`] active across
/// concurrent metadata/footer inspections while sibling scan partitions start and finish.
pub struct RuntimeIoGuard {
    _lease: PartitionLease,
}

impl fmt::Debug for RuntimeIoGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RuntimeIoGuard").finish()
    }
}

/// Builder for a process-wide [`ScandalRuntime`].
pub struct ScandalRuntimeBuilder {
    memory_budget_bytes: usize,
    custom_budget: Option<SegmentBudget>,
    accountant: Option<Arc<dyn HostMemoryAccountant>>,
    io_limits: IoLimits,
    pump_mode: IoPumpMode,
    page_cache: Option<Arc<S3FifoCache<ReadTarget, BufferHandle>>>,
    block_cache_cfg: Option<BlockCacheConfig>,
}

impl Default for ScandalRuntimeBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for ScandalRuntimeBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScandalRuntimeBuilder")
            .field("memory_budget_bytes", &self.memory_budget_bytes)
            .field("has_custom_budget", &self.custom_budget.is_some())
            .field("has_accountant", &self.accountant.is_some())
            .field("io_limits", &self.io_limits)
            .field("pump_mode", &self.pump_mode)
            .field("has_page_cache", &self.page_cache.is_some())
            .field("block_cache_cfg", &self.block_cache_cfg)
            .finish()
    }
}

impl ScandalRuntimeBuilder {
    /// Creates a new builder with default `256 MiB` segment budget, `IoLimits::default()`,
    /// `IoPumpMode::SharedRuntime`, and a `16 MiB + 4 MiB` `S3FifoCache`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            memory_budget_bytes: DEFAULT_RUNTIME_BUDGET_BYTES,
            custom_budget: None,
            accountant: None,
            io_limits: IoLimits::default(),
            pump_mode: IoPumpMode::SharedRuntime,
            page_cache: Some(Arc::new(S3FifoCache::new(
                DEFAULT_RUNTIME_PAGE_CACHE_DATA_BYTES,
                DEFAULT_RUNTIME_PAGE_CACHE_PINNED_BYTES,
            ))),
            block_cache_cfg: None,
        }
    }

    /// Sets the Host RAM byte ceiling for the shared [`SegmentBudget`].
    #[must_use]
    pub const fn with_memory_budget_bytes(mut self, bytes: usize) -> Self {
        self.memory_budget_bytes = bytes;
        self
    }

    /// Supplies a pre-configured [`SegmentBudget`] (e.g. with per-GPU `DeviceId` limits).
    #[must_use]
    pub fn with_segment_budget(mut self, budget: SegmentBudget) -> Self {
        self.memory_budget_bytes = budget.capacity_bytes();
        self.custom_budget = Some(budget);
        self
    }

    /// Attaches an external [`HostMemoryAccountant`] (e.g. `DataFusionMemoryAccountant`).
    #[must_use]
    pub fn with_accountant(mut self, accountant: Arc<dyn HostMemoryAccountant>) -> Self {
        self.accountant = Some(accountant);
        self
    }

    /// Configures global `IoScheduler` concurrency and in-flight byte limits.
    #[must_use]
    pub const fn with_io_limits(mut self, limits: IoLimits) -> Self {
        self.io_limits = limits;
        self
    }

    /// Configures the [`IoPumpMode`] (`SharedRuntime` vs `DedicatedThread`).
    #[must_use]
    pub const fn with_pump_mode(mut self, mode: IoPumpMode) -> Self {
        self.pump_mode = mode;
        self
    }

    /// Configures the shared [`S3FifoCache`] capacities (`data_cap_bytes` + `pinned_cap_bytes`).
    #[must_use]
    pub fn with_page_cache_bytes(mut self, data_cap_bytes: usize, pinned_cap_bytes: usize) -> Self {
        self.page_cache = Some(Arc::new(S3FifoCache::new(data_cap_bytes, pinned_cap_bytes)));
        self
    }

    /// Supplies a custom shared [`S3FifoCache`] instance.
    #[must_use]
    pub fn with_page_cache(mut self, cache: Arc<S3FifoCache<ReadTarget, BufferHandle>>) -> Self {
        self.page_cache = Some(cache);
        self
    }

    /// Disables the shared [`S3FifoCache`] on this runtime.
    #[must_use]
    pub fn without_page_cache(mut self) -> Self {
        self.page_cache = None;
        self
    }

    /// Enables native block-aligned [`S3FifoCache`] inside [`RuntimeIoRouter`] for `ObjectStore`
    /// and custom async drivers (`capacity_bytes` data tier, `block_size_bytes` alignment, e.g. `256 KiB`),
    /// accounted directly under the runtime's [`HostMemoryAccountant`].
    #[must_use]
    pub const fn with_block_cache(
        mut self,
        capacity_bytes: usize,
        block_size_bytes: usize,
    ) -> Self {
        if capacity_bytes == 0 {
            self.block_cache_cfg = None;
        } else {
            let pinned = match self.block_cache_cfg {
                Some(ref existing) => existing.pinned_cap_bytes,
                None => 0,
            };
            self.block_cache_cfg = Some(BlockCacheConfig {
                data_cap_bytes: capacity_bytes,
                pinned_cap_bytes: pinned,
                block_size_bytes: if block_size_bytes == 0 {
                    DEFAULT_RUNTIME_BLOCK_CACHE_BLOCK_BYTES
                } else {
                    block_size_bytes
                },
            });
        }
        self
    }

    /// Sets an optional dedicated `CacheTier::Pinned` reserve (`pinned_capacity_bytes`) for footer
    /// and small-dimension blocks in [`RuntimeIoRouter`]'s native block cache.
    #[must_use]
    pub const fn with_block_cache_pinned_bytes(mut self, pinned_capacity_bytes: usize) -> Self {
        if let Some(ref mut cfg) = self.block_cache_cfg {
            cfg.pinned_cap_bytes = pinned_capacity_bytes;
        } else if pinned_capacity_bytes > 0 {
            self.block_cache_cfg = Some(BlockCacheConfig {
                data_cap_bytes: 0,
                pinned_cap_bytes: pinned_capacity_bytes,
                block_size_bytes: DEFAULT_RUNTIME_BLOCK_CACHE_BLOCK_BYTES,
            });
        }
        self
    }

    /// Configures both data and pinned capacities alongside `block_size_bytes` for [`RuntimeIoRouter`]'s
    /// native block-aligned [`S3FifoCache`].
    #[must_use]
    pub const fn with_block_cache_tiered(
        mut self,
        data_capacity_bytes: usize,
        pinned_capacity_bytes: usize,
        block_size_bytes: usize,
    ) -> Self {
        if data_capacity_bytes == 0 && pinned_capacity_bytes == 0 {
            self.block_cache_cfg = None;
        } else {
            self.block_cache_cfg = Some(BlockCacheConfig {
                data_cap_bytes: data_capacity_bytes,
                pinned_cap_bytes: pinned_capacity_bytes,
                block_size_bytes: if block_size_bytes == 0 {
                    DEFAULT_RUNTIME_BLOCK_CACHE_BLOCK_BYTES
                } else {
                    block_size_bytes
                },
            });
        }
        self
    }

    /// Disables the native block-aligned [`S3FifoCache`] on [`RuntimeIoRouter`].
    #[must_use]
    pub const fn without_block_cache(mut self) -> Self {
        self.block_cache_cfg = None;
        self
    }

    /// Builds the shareable `Arc<ScandalRuntime>`.
    #[must_use]
    pub fn build(self) -> Arc<ScandalRuntime> {
        let mut budget = self
            .custom_budget
            .unwrap_or_else(|| SegmentBudget::new(self.memory_budget_bytes))
            .with_host_io_reservation(true);
        if let Some(acc) = self.accountant {
            budget = budget.with_accountant(acc);
        }
        let attached_accountant = budget.accountant().cloned();

        let page_cache = self.page_cache.map(|pc| match attached_accountant {
            Some(ref acc) => match Arc::try_unwrap(pc) {
                Ok(owned) => Arc::new(owned.with_accountant(Arc::clone(acc))),
                Err(shared) => shared,
            },
            None => pc,
        });

        let block_cache_pair = self.block_cache_cfg.map(|cfg| {
            let mut cache = S3FifoCache::new_for_block_size(
                cfg.data_cap_bytes,
                cfg.pinned_cap_bytes,
                cfg.block_size_bytes,
            );
            if let Some(ref acc) = attached_accountant {
                cache = cache.with_accountant(Arc::clone(acc));
            }
            (Arc::new(cache), cfg.block_size_bytes)
        });

        if attached_accountant.is_some() {
            let bc_weak = block_cache_pair.as_ref().map(|(c, _)| Arc::downgrade(c));
            let pc_weak = page_cache.as_ref().map(Arc::downgrade);
            if bc_weak.is_some() || pc_weak.is_some() {
                budget.set_aux_evictor(Arc::new(move |target_bytes| {
                    let mut freed = 0usize;
                    if let Some(ref w) = bc_weak
                        && let Some(bc) = w.upgrade()
                    {
                        freed = freed.saturating_add(bc.evict_bytes(target_bytes));
                    }
                    if freed < target_bytes
                        && let Some(ref w) = pc_weak
                        && let Some(pc) = w.upgrade()
                    {
                        freed = freed.saturating_add(pc.evict_bytes(target_bytes - freed));
                    }
                    freed
                }));
            }
        }

        let budget_arc = Arc::new(budget.clone());
        let scheduler = Arc::new(IoScheduler::new(self.io_limits, Some(budget)));
        let io_router = Arc::new(RuntimeIoRouter::with_block_cache(block_cache_pair.clone()));
        let pump = SharedIoPump::new(
            Arc::clone(&scheduler),
            Arc::clone(&io_router) as Arc<dyn HostIoDriver>,
            self.pump_mode,
        );

        let empty_plan = Arc::new(Plan::Concat {
            row_count: 0,
            dtype: DType::Null,
            children: Vec::new(),
        });
        let empty_bp = Arc::new(Blueprint::project_all(&DType::Null, None));
        let sentinel_scan = Arc::new(Scan::open_with_scheduler(
            empty_plan,
            empty_bp,
            Arc::clone(&scheduler),
            OrderMode::Unordered,
        ));

        let (block_cache, block_size_bytes) = match block_cache_pair {
            Some((c, b)) => (Some(c), Some(b)),
            None => (None, None),
        };

        Arc::new(ScandalRuntime {
            budget: budget_arc,
            scheduler,
            page_cache,
            block_cache,
            block_size_bytes,
            io_router,
            pump,
            sentinel_scan,
            pump_mode: self.pump_mode,
            io_limits: self.io_limits,
        })
    }
}

/// Process-wide shareable `scandal` runtime coordinating a single [`SegmentBudget`], [`IoScheduler`],
/// optional [`S3FifoCache`] page & block caches, and [`SharedIoPump`] across multiple concurrent `Scan`s.
pub struct ScandalRuntime {
    budget: Arc<SegmentBudget>,
    scheduler: Arc<IoScheduler>,
    page_cache: Option<Arc<S3FifoCache<ReadTarget, BufferHandle>>>,
    block_cache: Option<Arc<RuntimeBlockCache>>,
    block_size_bytes: Option<usize>,
    io_router: Arc<RuntimeIoRouter>,
    pump: Arc<SharedIoPump>,
    sentinel_scan: Arc<Scan>,
    pump_mode: IoPumpMode,
    io_limits: IoLimits,
}

impl Drop for ScandalRuntime {
    fn drop(&mut self) {
        let _ = self.clear_caches();
    }
}

impl fmt::Debug for ScandalRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScandalRuntime")
            .field("budget", &self.budget)
            .field("scheduler", &self.scheduler)
            .field("has_page_cache", &self.page_cache.is_some())
            .field("has_block_cache", &self.block_cache.is_some())
            .field("block_size_bytes", &self.block_size_bytes)
            .field("pump_mode", &self.pump_mode)
            .field("io_limits", &self.io_limits)
            .finish()
    }
}

impl ScandalRuntime {
    /// Creates a `ScandalRuntime` with `memory_budget_bytes` and default I/O and cache settings.
    #[must_use]
    pub fn new(memory_budget_bytes: usize) -> Arc<Self> {
        Self::builder()
            .with_memory_budget_bytes(memory_budget_bytes)
            .build()
    }

    /// Returns a [`ScandalRuntimeBuilder`] for configuring memory budget, accountant, I/O limits,
    /// `S3FifoCache`, and `IoPumpMode`.
    #[must_use]
    pub fn builder() -> ScandalRuntimeBuilder {
        ScandalRuntimeBuilder::new()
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

    /// Optional shared [`S3FifoCache`] for point-probe and warm metadata/page reuse.
    #[must_use]
    pub const fn page_cache(&self) -> Option<&Arc<S3FifoCache<ReadTarget, BufferHandle>>> {
        self.page_cache.as_ref()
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
    /// native [`S3FifoCache`] (and accounted in [`HostMemoryAccountant`]).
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

    /// Configured [`IoPumpMode`].
    #[must_use]
    pub const fn pump_mode(&self) -> IoPumpMode {
        self.pump_mode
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
        let mut lease = self.pump.acquire_lease(Arc::clone(&self.sentinel_scan));
        lease.mark_completed_cleanly();
        RuntimeIoGuard { _lease: lease }
    }

    /// Opens a [`Scan`] wired directly onto this runtime's shared [`IoScheduler`] and [`SegmentBudget`].
    #[must_use]
    pub fn open_scan(
        &self,
        plan: Arc<Plan>,
        blueprint: Arc<Blueprint>,
        order_mode: OrderMode,
    ) -> Scan {
        Scan::open_with_scheduler(plan, blueprint, Arc::clone(&self.scheduler), order_mode)
    }

    /// Registers a local file onto the shared [`IoScheduler`] and `pread` [`RuntimeIoRouter`].
    pub fn register_local_file(
        &self,
        path: impl AsRef<Path>,
        concurrency: usize,
        coalesce: Option<CoalesceConfig>,
    ) -> std::io::Result<(ObjectId, u64)> {
        let path_ref = path.as_ref();
        let meta = std::fs::metadata(path_ref)?;
        let len = meta.len();
        let loc = format!("file://{}", path_ref.to_string_lossy());
        let obj_id = self.scheduler.register(ObjectSpec::new(
            ObjectIdentity::named(loc),
            concurrency,
            coalesce,
            Some(len),
        ));
        let _ = self.io_router.register_local_file(obj_id, path_ref)?;
        Ok((obj_id, len))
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
        let qualified = format!(
            "objstore@{:x}://{}",
            Arc::as_ptr(&store).addr(),
            path.as_ref()
        );
        let obj_id = self.scheduler.register(ObjectSpec::new(
            ObjectIdentity::named(qualified),
            concurrency,
            coalesce,
            size,
        ));
        self.io_router
            .register_object_store_path_with_size(obj_id, store, path, size);
        obj_id
    }

    /// Registers an in-memory `Bytes` object onto the shared [`IoScheduler`] and [`RuntimeIoRouter`].
    pub fn register_memory_object(&self, spec: ObjectSpec, data: Bytes) -> ObjectId {
        let obj_id = self.scheduler.register(spec);
        self.io_router.register_memory_object(obj_id, data);
        obj_id
    }

    /// Registers an object backed by an arbitrary [`HostIoDriver`] onto the shared runtime.
    pub fn register_custom_object(
        &self,
        spec: ObjectSpec,
        driver: Arc<dyn HostIoDriver>,
    ) -> ObjectId {
        let known_size = spec.len;
        let obj_id = self.scheduler.register(spec);
        self.io_router
            .register_driver_with_size(obj_id, driver, known_size);
        obj_id
    }

    /// Evicts all entries from the native block [`S3FifoCache`], optional page [`S3FifoCache`],
    /// and shared [`SegmentBudget`] LRU cache (shrinking all accounted bytes back to `0 B`),
    /// returning total bytes reclaimed across all caches.
    pub fn clear_caches(&self) -> usize {
        let mut reclaimed = 0usize;
        if let Some(ref bc) = self.block_cache {
            reclaimed = reclaimed.saturating_add(bc.clear_reclaimed());
        }
        if let Some(ref pc) = self.page_cache {
            reclaimed = reclaimed.saturating_add(pc.clear_reclaimed());
        }
        reclaimed.saturating_add(self.budget.clear_cache())
    }
}
