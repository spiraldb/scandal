//! Block-aligned cache read-through helpers for [`RuntimeIoRouter`].

use std::ops::Range;
use std::sync::{Arc, Weak};

use futures::future::BoxFuture;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{ByteBuffer, ByteBufferMut};
use vortex_error::{SharedVortexResult, vortex_err};

use scandal::budget::{CacheTier, CachedPermit, PinnedKind};
use scandal::cache::{
    CacheLookupCtx, CacheNamespace, CacheStoreCandidate, CacheWritePayload, CanonicalFingerprint,
    ScanKvCache,
};
use scandal::host::HostIoDriver;
use scandal::io::{ByteRead, IoScheduler, ObjectIdentity, PhysicalRead, ReadExpansion, ReadResult};

use super::RuntimeBlockCache;
use super::router::{RegisteredObjectMeta, RuntimeBlockKey, RuntimeIoRouter};

struct BlockKeys<'a> {
    generation: u64,
    block_size: u64,
    shared: Option<(&'a ObjectIdentity, u32)>,
}

impl<'a> BlockKeys<'a> {
    fn new(identity: &'a ObjectIdentity, generation: u64, block_size: u64) -> Self {
        // The persistent key format has a 32-bit size. Never truncate a larger block
        // or publish an unversioned route to a shared KV backend.
        let shared = u32::try_from(block_size)
            .ok()
            .filter(|_| identity.version.as_ref().is_some_and(|v| !v.is_empty()))
            .map(|size| (identity, size));
        Self {
            generation,
            block_size,
            shared,
        }
    }

    fn key(&self, block_index: u64) -> RuntimeBlockKey {
        match self.shared {
            Some((identity, size)) => RuntimeBlockKey::Versioned(CanonicalFingerprint::block_key(
                identity,
                block_index,
                size,
            )),
            None => RuntimeBlockKey::Route {
                generation: self.generation,
                block_index,
                block_size: self.block_size,
            },
        }
    }
}

/// Both drivers make the same lookup, expansion and publication decisions.
/// The async driver can additionally consult the persistent block cache.
struct ReadThrough<'a> {
    scheduler: &'a Weak<IoScheduler>,
    request: &'a PhysicalRead,
    keys: BlockKeys<'a>,
    size: Option<u64>,
    cache: Option<&'a RuntimeBlockCache>,
    kv: Option<(&'a ScanKvCache, u64)>,
}

struct Blocks {
    range: Range<u64>,
    first: u64,
    values: Vec<Option<ByteBuffer>>,
}

struct Expansion<'a> {
    _window: ReadExpansion<'a>,
    grant: CachedPermit,
    block: u64,
}

// Translate the overlapping file coordinates into one buffer's offsets.
fn overlap(source: &Range<u64>, wanted: &Range<u64>) -> Option<Range<usize>> {
    let start = usize::try_from(wanted.start.saturating_sub(source.start)).ok()?;
    let end = usize::try_from(wanted.end.min(source.end).checked_sub(source.start)?).ok()?;
    (start < end).then_some(start..end)
}

impl<'a> ReadThrough<'a> {
    fn new(
        router: &'a RuntimeIoRouter,
        request: &'a PhysicalRead,
        meta: RegisteredObjectMeta,
        block_size: u64,
        cache: Option<&'a RuntimeBlockCache>,
        rtt: Option<u64>,
    ) -> Self {
        let keys = BlockKeys::new(&request.identity, meta.generation, block_size);
        let kv = router
            .kv_cache
            .as_ref()
            .filter(|_| keys.shared.is_some())
            .zip(rtt)
            .map(|((kv, _), cost)| (kv.as_ref(), cost));
        Self {
            scheduler: &router.scheduler,
            request,
            keys,
            // A routed registration can outlive or replace a driver.
            // Only a standalone router owns the route's size hint.
            size: router
                .scheduler
                .upgrade()
                .map_or(meta.known_size, |io| io.object_len(request.object)),
            cache,
            kv,
        }
    }

    fn block(&self, b: u64, size: Option<u64>) -> Range<u64> {
        let start = b * self.keys.block_size;
        start
            ..start
                .saturating_add(self.keys.block_size)
                .min(size.unwrap_or(u64::MAX))
    }

    fn tier(&self, b: u64, size: Option<u64>) -> CacheTier {
        if size.is_some_and(|sz| b == sz.saturating_sub(1) / self.keys.block_size) {
            CacheTier::Pinned(PinnedKind::Footer)
        } else {
            CacheTier::Data
        }
    }

    // Async preflight must leave misses uncounted until the real lookup.
    fn lookup(&self, preflight: bool) -> Option<Blocks> {
        let range = self.request.read.response_range(self.size)?;
        let first = range.start / self.keys.block_size;
        let past = if range.is_empty() {
            first
        } else {
            range.end.div_ceil(self.keys.block_size)
        };
        if preflight
            && past > first + 1
            && !(first..past).all(|b| self.cache.is_some_and(|c| c.contains(&self.keys.key(b))))
        {
            return None;
        }
        let mut values = Vec::new();
        for b in first..past {
            let key = self.keys.key(b);
            let hit = if preflight {
                Some(self.cache?.get_if_present(&key)?)
            } else {
                self.cache.and_then(|c| c.get(&key))
            };
            values.push(hit);
        }
        Some(Blocks {
            range,
            first,
            values,
        })
    }

    async fn probe_kv(&self, blocks: &mut Blocks) {
        let Some((kv, object_rtt_ns)) = self.kv else {
            return;
        };
        let ctx = CacheLookupCtx {
            namespace: CacheNamespace::Block,
            object_rtt_ns,
            row_count: 0,
            has_version_token: true,
        };
        if !kv.should_lookup(&ctx) {
            return;
        }
        for (i, slot) in blocks.values.iter_mut().enumerate() {
            if slot.is_some() {
                continue;
            }
            let b = blocks.first + i as u64;
            let key = self.keys.key(b);
            let RuntimeBlockKey::Versioned(token) = key else {
                continue;
            };
            let span = self.block(b, self.size);
            if let Some(hit) = kv.get_single_flight(token).await
                && hit.len() as u64 == span.end - span.start
                && !hit.is_empty()
            {
                if let Some(cache) = self.cache {
                    cache.copy(key, hit.as_slice(), self.tier(b, self.size));
                }
                *slot = Some(hit);
            }
        }
    }

    fn hit(&self, blocks: Option<Blocks>) -> Option<ReadResult> {
        let blocks = blocks?;
        if blocks.values.iter().any(Option::is_none) {
            return None;
        }
        let len = usize::try_from(blocks.range.end - blocks.range.start).ok()?;
        let mut out = ByteBufferMut::with_capacity_aligned(len, self.request.read.alignment());
        for (i, value) in blocks.values.into_iter().enumerate() {
            let span = self.block(blocks.first + i as u64, self.size);
            out.extend_from_slice(value?.as_slice().get(overlap(&span, &blocks.range)?)?);
        }
        debug_assert_eq!(out.len(), len);
        Some(ReadResult::new(
            BufferHandle::new_host(out.freeze()),
            self.size,
        ))
    }

    // A wider transfer requires both the entire second allocation and
    // incremental window credit. Otherwise retain the admitted read.
    fn expand<'s>(
        &self,
        scheduler: Option<&'s IoScheduler>,
        request: &mut PhysicalRead,
    ) -> Option<Expansion<'s>> {
        let scheduler = scheduler?;
        let size = self.size?;
        let range = self.request.read.response_range(Some(size))?;
        if range.is_empty() {
            return None;
        }
        let block = range.start / self.keys.block_size;
        let span = self.block(block, Some(size));
        if range.end > span.end {
            return None;
        }
        let len = u32::try_from(span.end - span.start).ok()?;
        let extra = (len as usize).checked_sub(request.read.len())?;
        if extra == 0 {
            return None;
        }
        let grant = match self.cache {
            Some(cache) => cache.reserve(len as usize)?,
            None => scheduler
                .budget()?
                .try_reserve_cached_external(len as usize)?,
        };
        let window = scheduler.try_expand_read(extra)?;
        request.read = ByteRead::range(span.start, len);
        Some(Expansion {
            _window: window,
            grant,
            block,
        })
    }

    // A failed optional widening falls back to the exact request.
    // A different object extent is terminal even for that request.
    fn expanded(
        &self,
        response: SharedVortexResult<ReadResult>,
        grant: Expansion<'_>,
    ) -> Option<SharedVortexResult<ReadResult>> {
        match response.and_then(|read| self.publish(read, Some(grant))) {
            Err(error) if !ReadResult::conflicts(&error) => None,
            result => Some(result),
        }
    }

    fn publish(
        &self,
        read: ReadResult,
        expansion: Option<Expansion<'_>>,
    ) -> SharedVortexResult<ReadResult> {
        read.check_extent(self.size)?;
        let size = self.size.or(read.object_len);
        // Extent discovery belongs to the scheduler. The router can use a
        // complete, well-formed response to cache its own addressed bytes.
        if size == Some(u64::MAX) {
            return Err(Arc::new(vortex_err!("invalid object length")));
        }
        let Some(range) = self.request.read.response_range(size) else {
            return Ok(read);
        };
        let Some(host) = read.bytes.as_host_opt() else {
            return Err(Arc::new(vortex_err!("block read returned device memory")));
        };
        if let Some(Expansion {
            grant,
            block,
            _window,
        }) = expansion
        {
            let span = self.block(block, size);
            if host.len() != grant.bytes() {
                return Err(Arc::new(vortex_err!("incomplete expanded block read")));
            }
            let relative = overlap(&span, &range)
                .ok_or_else(|| Arc::new(vortex_err!("invalid block extent")))?;
            let out = ByteBuffer::copy_from_aligned(
                &host.as_slice()[relative],
                self.request.read.alignment(),
            );
            let key = self.keys.key(block);
            if let Some((kv, cost)) = self.kv {
                maybe_enqueue_kv_block(kv, key, cost, host.as_slice());
            }
            if let Some(cache) = self.cache {
                cache.store(key, read.bytes.unwrap_host(), grant, self.tier(block, size));
            } else {
                drop(read);
                drop(grant);
            }
            return Ok(ReadResult::new(BufferHandle::new_host(out), size));
        }
        if host.len() as u64 != range.end - range.start {
            // Short or oversized responses belong to the scheduler's
            // failure path. Never seed a future hit from them.
            return Ok(read);
        }
        if self.size.is_none()
            && !self
                .scheduler
                .upgrade()
                .is_some_and(|io| io.confirm_cache_extent(self.request, &read))
        {
            return Ok(read);
        }
        // Exact transfers are already paid for. Cache only full blocks
        // and never let a block alias keep the response alive.
        let first = range.start.div_ceil(self.keys.block_size);
        for b in first..range.end.div_ceil(self.keys.block_size) {
            let span = self.block(b, size);
            if span.end > range.end || span.is_empty() {
                break;
            }
            let Some(part) = overlap(&range, &span) else {
                continue;
            };
            let bytes = &host.as_slice()[part];
            let key = self.keys.key(b);
            if let Some(cache) = self.cache
                && !cache.contains(&key)
            {
                cache.copy(key, bytes, self.tier(b, size));
            }
            if let Some((kv, cost)) = self.kv {
                maybe_enqueue_kv_block(kv, key, cost, bytes);
            }
        }
        Ok(read)
    }
}

impl RuntimeIoRouter {
    pub(super) fn execute_cached_sync(
        &self,
        drv: &Arc<dyn HostIoDriver>,
        drv_is_sync: bool,
        cache: &Arc<RuntimeBlockCache>,
        block_size: u64,
        meta: RegisteredObjectMeta,
        pr: PhysicalRead,
    ) -> Option<SharedVortexResult<ReadResult>> {
        let plan = ReadThrough::new(self, &pr, meta, block_size, Some(cache), None);
        if let Some(hit) = plan.hit(plan.lookup(!drv_is_sync)) {
            return Some(Ok(hit));
        }
        if !drv_is_sync {
            return None;
        }
        let scheduler = self.scheduler.upgrade();
        let mut request = pr.clone();
        if let Some(extra) = plan.expand(scheduler.as_deref(), &mut request)
            && let Some(response) = drv.execute_read_sync(request)
            && let Some(result) = plan.expanded(response, extra)
        {
            return Some(result);
        }
        Some(
            drv.execute_read_sync(pr.clone())?
                .and_then(|response| plan.publish(response, None)),
        )
    }

    pub(super) fn execute_cached_async<'a>(
        &'a self,
        drv: Arc<dyn HostIoDriver>,
        cache: Option<Arc<RuntimeBlockCache>>,
        block_size: u64,
        meta: RegisteredObjectMeta,
        pr: PhysicalRead,
        scheduler: Option<&'a IoScheduler>,
    ) -> BoxFuture<'a, SharedVortexResult<ReadResult>> {
        let rtt = self.resolve_object_rtt_ns(&pr, drv.is_synchronous());
        Box::pin(async move {
            let plan = ReadThrough::new(self, &pr, meta, block_size, cache.as_deref(), Some(rtt));
            if plan.cache.is_none() && plan.kv.is_none() {
                return drv.execute_read_with_scheduler(pr, scheduler).await;
            }
            if let Some(mut blocks) = plan.lookup(false) {
                plan.probe_kv(&mut blocks).await;
                if let Some(hit) = plan.hit(Some(blocks)) {
                    return Ok(hit);
                }
            }
            let local = self.scheduler.upgrade();
            let mut request = pr.clone();
            if let Some(extra) = plan.expand(scheduler.or(local.as_deref()), &mut request)
                && let Some(result) = plan.expanded(
                    drv.execute_read_with_scheduler(request, scheduler).await,
                    extra,
                )
            {
                return result;
            }
            let response = drv
                .execute_read_with_scheduler(pr.clone(), scheduler)
                .await?;
            plan.publish(response, None)
        })
    }
}

fn maybe_enqueue_kv_block(
    kv: &ScanKvCache,
    key: RuntimeBlockKey,
    object_rtt_ns: u64,
    blk_buf: &[u8],
) {
    let RuntimeBlockKey::Versioned(bkey) = key else {
        return;
    };
    let len_u64 = u64::try_from(blk_buf.len()).unwrap_or(u64::MAX);
    let candidate = CacheStoreCandidate {
        namespace: CacheNamespace::Block,
        key: bkey,
        object_rtt_ns,
        storage_bytes_read: len_u64,
        rows_scanned: 0,
        rows_output: 0,
        estimated_bytes: blk_buf.len().max(1),
        has_version_token: true,
    };

    let _ = kv.maybe_enqueue_write(&candidate, move || {
        CacheWritePayload::Raw(ByteBuffer::copy_from(blk_buf))
    });
}
