//! Block-aligned cache read-through helpers for [`RuntimeIoRouter`].

use std::ops::Range;
use std::sync::{Arc, Weak};

use futures::future::BoxFuture;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{ByteBuffer, ByteBufferMut};
use vortex_error::{SharedVortexResult, vortex_err};

use scandal::budget::{CacheTier, PinnedKind, ResidentBytesPermit};
use scandal::cache::{
    CacheLookupCandidate, CacheNamespace, CacheStoreCandidate, CacheWritePayload,
    CanonicalFingerprint, ScanKvCache,
};
use scandal::host::HostIoDriver;
use scandal::io::{
    ByteRead, ExtraReadBytesPermit, IoScheduler, ObjectIdentity, PhysicalRead, PhysicalReadResult,
};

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
            .filter(|_| identity.revision.is_pinned())
            .map(|size| (identity, size));
        Self {
            generation,
            block_size,
            shared,
        }
    }

    fn key(&self, block_index: u64, object_len: Option<u64>) -> RuntimeBlockKey {
        match self.shared {
            Some((identity, size)) => RuntimeBlockKey::Versioned(CanonicalFingerprint::block_key(
                identity,
                object_len,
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
    scheduler: Option<&'a Weak<IoScheduler>>,
    request: &'a PhysicalRead,
    keys: BlockKeys<'a>,
    size: Option<u64>,
    cache: Option<&'a RuntimeBlockCache>,
    kv: Option<(&'a ScanKvCache, u64)>,
}

// The response is covered by the issued read. No borrowed cache
// allocation needs to cross an await for a different block.
struct Fill {
    range: Range<u64>,
    out: ByteBufferMut,
    blocks: Range<u64>,
}

impl Fill {
    fn copy(&mut self, span: &Range<u64>, bytes: &[u8]) -> Option<()> {
        self.out
            .extend_from_slice(bytes.get(overlap(span, &self.range)?)?);
        Some(())
    }

    fn finish(self, size: Option<u64>) -> Option<PhysicalReadResult> {
        (self.out.len() as u64 == self.range.end - self.range.start)
            .then(|| PhysicalReadResult::new(BufferHandle::new_host(self.out.freeze()), size))
    }
}

struct Expansion<'a> {
    _window: ExtraReadBytesPermit<'a>,
    grant: ResidentBytesPermit,
    block: u64,
}

// Translate the overlapping file coordinates into one buffer's offsets.
fn overlap(source: &Range<u64>, wanted: &Range<u64>) -> Option<Range<usize>> {
    let start = usize::try_from(wanted.start.saturating_sub(source.start)).ok()?;
    let end = usize::try_from(wanted.end.min(source.end).checked_sub(source.start)?).ok()?;
    (start < end).then_some(start..end)
}

enum Lookup {
    Hit(PhysicalReadResult),
    Fill(Fill),
}

impl<'a> ReadThrough<'a> {
    fn new(
        router: &'a RuntimeIoRouter,
        request: &'a PhysicalRead,
        meta: RegisteredObjectMeta,
        block_size: u64,
        cache: Option<&'a RuntimeBlockCache>,
    ) -> Self {
        let keys = BlockKeys::new(&request.identity, meta.generation, block_size);
        let kv = router
            .kv_cache
            .as_ref()
            .filter(|_| meta.is_async && keys.shared.is_some())
            .map(|(kv, _)| (kv.as_ref(), router.resolve_object_rtt_ns(request)));
        Self {
            scheduler: router.scheduler.as_ref(),
            request,
            keys,
            // A routed registration can outlive or replace a driver.
            // Only a standalone router owns the route's size hint.
            size: router
                .scheduler
                .as_ref()
                .and_then(Weak::upgrade)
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
    fn lookup(&self, preflight: bool) -> Option<Lookup> {
        let range = self.request.read.response_range(self.size)?;
        let first = range.start / self.keys.block_size;
        let past = if range.is_empty() {
            first
        } else {
            range.end.div_ceil(self.keys.block_size)
        };
        let align = self.request.read.alignment();
        if past == first {
            return Some(Lookup::Hit(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBufferMut::empty_aligned(align).freeze()),
                self.size,
            )));
        }
        if preflight
            && past > first + 1
            && !(first..past).all(|b| {
                self.cache
                    .is_some_and(|c| c.contains(&self.keys.key(b, self.size)))
            })
        {
            return None;
        }
        let first_key = self.keys.key(first, self.size);
        let first_hit = self.cache.and_then(|c| {
            if preflight {
                c.get_if_present(&first_key)
            } else {
                c.get(&first_key)
            }
        });
        let len = usize::try_from(range.end - range.start).ok()?;
        let Some(hit) = first_hit else {
            self.kv?;
            return Some(Lookup::Fill(Fill {
                range,
                out: ByteBufferMut::with_capacity_aligned(len, align),
                blocks: first..past,
            }));
        };
        if past == first + 1 {
            let span = overlap(&self.block(first, self.size), &range)?;
            let sliced = hit.slice(span);
            if sliced.is_aligned(align) {
                return Some(Lookup::Hit(PhysicalReadResult::new(
                    BufferHandle::new_host(sliced),
                    self.size,
                )));
            }
            let mut out = ByteBufferMut::with_capacity_aligned(len, align);
            out.extend_from_slice(sliced.as_slice());
            return Some(Lookup::Hit(PhysicalReadResult::new(
                BufferHandle::new_host(out.freeze()),
                self.size,
            )));
        }
        let mut fill = Fill {
            range,
            out: ByteBufferMut::with_capacity_aligned(len, align),
            blocks: (first + 1)..past,
        };
        fill.copy(&self.block(first, self.size), hit.as_slice())?;
        Some(Lookup::Fill(fill))
    }

    // Stop at the first unresolved block. Neither the number of cache
    // misses nor the block size requires another allocation.
    fn next_miss(&self, fill: &mut Fill, preflight: bool) -> Option<u64> {
        while let Some(b) = fill.blocks.next() {
            let key = self.keys.key(b, self.size);
            let cached = self.cache.and_then(|c| {
                if preflight {
                    c.get_if_present(&key)
                } else {
                    c.get(&key)
                }
            });
            let Some(hit) = cached else { return Some(b) };
            fill.copy(&self.block(b, self.size), hit.as_slice())?;
        }
        None
    }

    async fn cached(&self, scheduler: Option<&IoScheduler>) -> Option<PhysicalReadResult> {
        let mut fill = match self.lookup(false)? {
            Lookup::Hit(hit) => return Some(hit),
            Lookup::Fill(fill) => fill,
        };
        let mut missing = self.next_miss(&mut fill, false);
        if missing.is_none() {
            return fill.finish(self.size);
        }
        let (kv, object_rtt_ns) = self.kv?;
        if !kv.should_lookup(&CacheLookupCandidate {
            namespace: CacheNamespace::Block,
            object_rtt_ns,
            row_count: 0,
            has_version_token: true,
        }) {
            return None;
        }
        while let Some(b) = missing {
            let key = self.keys.key(b, self.size);
            let RuntimeBlockKey::Versioned(token) = key else {
                return None;
            };
            let span = self.block(b, self.size);
            let bytes = usize::try_from(span.end - span.start).ok()?;
            // One backend value at a time. A backend may return a view into
            // a larger private allocation. Never import that owner into L1.
            let grant = match scheduler.and_then(IoScheduler::budget) {
                Some(pool) => Some(pool.try_reserve_resident_bytes(bytes)?),
                None => match self.cache {
                    Some(cache) => Some(cache.reserve(bytes)?),
                    None => None,
                },
            };
            let hit = kv.get_single_flight(token).await?;
            if hit.len() != bytes {
                return None;
            }
            fill.copy(&span, hit.as_slice())?;
            if let Some(cache) = self.cache {
                cache.copy(key, hit.as_slice(), self.tier(b, self.size));
            }
            drop(hit);
            drop(grant);
            missing = self.next_miss(&mut fill, false);
        }
        fill.finish(self.size)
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
                .try_reserve_resident_bytes(len as usize)?,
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
        response: SharedVortexResult<PhysicalReadResult>,
        expansion: Expansion<'_>,
    ) -> Option<SharedVortexResult<PhysicalReadResult>> {
        // The optional allocation and its window must outlive even a
        // malformed response. Bind the payload last and move its grant
        // only when the cache takes ownership of both.
        let read = match response {
            Err(error) if PhysicalReadResult::conflicts(&error) => return Some(Err(error)),
            Err(_) => return None,
            Ok(read) => read,
        };
        if let Err(error) = read.check_extent(self.size) {
            return Some(Err(error));
        }
        let range = self.request.read.response_range(self.size)?;
        let host = read.bytes.as_host_opt()?;
        if host.len() != expansion.grant.bytes() {
            return None;
        }
        let span = self.block(expansion.block, self.size);
        let relative = overlap(&span, &range)?;
        let out = ByteBuffer::copy_from_aligned(
            &host.as_slice()[relative],
            self.request.read.alignment(),
        );
        let key = self.keys.key(expansion.block, self.size);
        if let Some((kv, cost)) = self.kv {
            maybe_enqueue_kv_block(kv, key, cost, host.clone());
        }
        if let Some(cache) = self.cache {
            cache.store(
                key,
                read.bytes.unwrap_host(),
                expansion.grant,
                self.tier(expansion.block, self.size),
            );
        }
        Some(Ok(PhysicalReadResult::new(
            BufferHandle::new_host(out),
            self.size,
        )))
    }

    fn publish(&self, read: PhysicalReadResult) -> SharedVortexResult<PhysicalReadResult> {
        read.check_extent(self.size)?;
        let size = self.size.or(read.object_len_bytes);
        if size == Some(u64::MAX) {
            return Err(Arc::new(vortex_err!("invalid object length")));
        }
        let Some(range) = self.request.read.response_range(size) else {
            return Ok(read);
        };
        let Some(host) = read.bytes.as_host_opt() else {
            return Err(Arc::new(vortex_err!("block read returned device memory")));
        };
        if !read.aligned_host(self.request.read) || host.len() as u64 != range.end - range.start {
            // Short or oversized responses belong to the scheduler's
            // failure path. Never seed a future hit from them.
            return Ok(read);
        }
        if self.size.is_none()
            && !self
                .scheduler
                .and_then(Weak::upgrade)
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
            let bytes = host.slice_unaligned(part);
            let key = self.keys.key(b, size);
            if let Some(cache) = self.cache
                && !cache.contains(&key)
            {
                cache.copy(key, bytes.as_slice(), self.tier(b, size));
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
        cache: &Arc<RuntimeBlockCache>,
        block_size: u64,
        meta: RegisteredObjectMeta,
        pr: PhysicalRead,
    ) -> Option<SharedVortexResult<PhysicalReadResult>> {
        let plan = ReadThrough::new(self, &pr, meta, block_size, Some(cache));
        // A synchronous lookup has no backend and can only inspect L1.
        match plan.lookup(meta.is_async) {
            Some(Lookup::Hit(hit)) => return Some(Ok(hit)),
            Some(Lookup::Fill(mut fill))
                if plan.next_miss(&mut fill, meta.is_async).is_none() =>
            {
                if let Some(hit) = fill.finish(plan.size) {
                    return Some(Ok(hit));
                }
            }
            _ => {}
        }
        if meta.is_async {
            return None;
        }
        let scheduler = self.scheduler.as_ref().and_then(Weak::upgrade);
        let mut request = pr.clone();
        if let Some(extra) = plan.expand(scheduler.as_deref(), &mut request)
            && let Some(response) = drv.execute_read_sync(request)
            && let Some(result) = plan.expanded(response, extra)
        {
            return Some(result);
        }
        Some(
            drv.execute_read_sync(pr.clone())?
                .and_then(|response| plan.publish(response)),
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
    ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
        Box::pin(async move {
            let plan = ReadThrough::new(self, &pr, meta, block_size, cache.as_deref());
            if plan.cache.is_none() && plan.kv.is_none() {
                return drv.execute_read_with_scheduler(pr, scheduler).await;
            }
            let local = self.scheduler.as_ref().and_then(Weak::upgrade);
            let scheduler = scheduler.or(local.as_deref());
            if let Some(hit) = plan.cached(scheduler).await {
                return Ok(hit);
            }
            let mut request = pr.clone();
            if let Some(extra) = plan.expand(scheduler, &mut request)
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
            plan.publish(response)
        })
    }
}

fn maybe_enqueue_kv_block(
    kv: &ScanKvCache,
    key: RuntimeBlockKey,
    object_rtt_ns: u64,
    blk_buf: ByteBuffer,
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

    let _ = kv.maybe_enqueue_write(&candidate, move || CacheWritePayload::Raw(blk_buf));
}
