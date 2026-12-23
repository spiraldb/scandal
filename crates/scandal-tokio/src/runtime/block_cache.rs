//! Block-aligned cache read-through helpers for [`RuntimeIoRouter`].

use std::ops::Range;
use std::sync::{Arc, Weak};

use futures::future::BoxFuture;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer, ByteBufferMut};
use vortex_error::{SharedVortexResult, vortex_err};

use scandal::budget::{CacheTier, DetachPolicy, PinnedKind, ResidentBytesPermit};
use scandal::cache::{
    BlockKeyHasher, CacheLookupCandidate, CacheNamespace, CacheStoreCandidate, CacheWritePayload,
    CanonicalFingerprint, ScanKvCache,
};
use scandal::host::HostIoDriver;
use scandal::io::{
    ByteRead, ExtraReadBytesPermit, IoScheduler, ObjectIdentity, PhysicalRead, PhysicalReadResult,
};

use super::RuntimeBlockCache;
use super::blocks::Piece;
use super::router::{RegisteredObjectMeta, RuntimeBlockKey, RuntimeIoRouter};

struct BlockKeys<'a> {
    generation: u64,
    block_size: u64,
    shared: Option<(&'a ObjectIdentity, u32)>,
    cached_len: Option<u64>,
    cached_hasher: Option<BlockKeyHasher>,
    cached_single: Option<(u64, RuntimeBlockKey)>,
    cached_extra: Vec<(u64, RuntimeBlockKey)>,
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
            cached_len: None,
            cached_hasher: None,
            cached_single: None,
            cached_extra: Vec::new(),
        }
    }

    fn key(&mut self, block_index: u64, object_len: Option<u64>) -> RuntimeBlockKey {
        let Some((identity, size)) = self.shared else {
            return RuntimeBlockKey::Route {
                generation: self.generation,
                block_index,
                block_size: self.block_size,
            };
        };
        if self.cached_len != object_len || self.cached_hasher.is_none() {
            self.cached_len = object_len;
            self.cached_hasher = Some(CanonicalFingerprint::block_key_hasher(identity, object_len));
            self.cached_single = None;
            self.cached_extra.clear();
        }
        if let Some((cached_idx, key)) = self.cached_single
            && cached_idx == block_index
        {
            return key;
        }
        if let Some(&(_, key)) = self
            .cached_extra
            .iter()
            .find(|&&(cached_idx, _)| cached_idx == block_index)
        {
            return key;
        }
        let hasher = self
            .cached_hasher
            .get_or_insert_with(|| CanonicalFingerprint::block_key_hasher(identity, object_len));
        let key = RuntimeBlockKey::Versioned(hasher.key(block_index, size));
        if self.cached_single.is_none() {
            self.cached_single = Some((block_index, key));
        } else {
            self.cached_extra.push((block_index, key));
        }
        key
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

enum Lookup {
    Hit(PhysicalReadResult),
    Missing(Fill, u64),
}

// Allocate the response only after a hit. No borrowed cache allocation
// crosses an await for another block.
struct Fill {
    range: Range<u64>,
    out: Option<ByteBufferMut>,
    alignment: Alignment,
    blocks: Range<u64>,
}

impl Fill {
    fn append(&mut self, part: &[u8]) -> Option<()> {
        let len = usize::try_from(self.range.end - self.range.start).ok()?;
        self.out
            .get_or_insert_with(|| ByteBufferMut::with_capacity_aligned(len, self.alignment))
            .extend_from_slice(part);
        Some(())
    }

    fn finish(self, size: Option<u64>) -> Option<PhysicalReadResult> {
        let out = self
            .out
            .unwrap_or_else(|| ByteBufferMut::empty_aligned(self.alignment));
        (out.len() as u64 == self.range.end - self.range.start)
            .then(|| PhysicalReadResult::new(BufferHandle::new_host(out.freeze()), size))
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
    fn lookup(&mut self, preflight: bool) -> Option<Lookup> {
        let range = self.request.read.response_range(self.size)?;
        let first = range.start / self.keys.block_size;
        let past = if range.is_empty() {
            first
        } else {
            range.end.div_ceil(self.keys.block_size)
        };
        // Probe a single async block inline. Assemble larger responses
        // once on the executor, avoiding a contains + get pass over L1.
        if preflight && past - first > 1 {
            return None;
        }
        let mut fill = Fill {
            range,
            alignment: self.request.read.alignment(),
            out: None,
            blocks: first..past,
        };
        if past - first == 1 {
            let b = fill.blocks.next()?;
            let Some(hit) = self.cached_part(b, &fill.range, preflight) else {
                return Some(Lookup::Missing(fill, b));
            };
            // L1 owns an independent grant that survives eviction. aligned()
            // retains its slice unless this caller needs stricter alignment.
            let bytes = hit.aligned(fill.alignment);
            return Some(Lookup::Hit(PhysicalReadResult::new(
                BufferHandle::new_host(bytes),
                self.size,
            )));
        }
        match self.next_miss(&mut fill) {
            Some(b) => Some(Lookup::Missing(fill, b)),
            None => fill.finish(self.size).map(Lookup::Hit),
        }
    }

    fn cached_part(&mut self, b: u64, range: &Range<u64>, preflight: bool) -> Option<ByteBuffer> {
        let cache = self.cache?;
        let span = self.block(b, self.size);
        let key = self.keys.key(b, self.size);
        cache.slice(
            key,
            usize::try_from(span.end - span.start).ok()?,
            overlap(&span, range)?,
            preflight,
        )
    }

    // Stop at the first unresolved block. Neither the number of cache
    // misses nor the block size requires another allocation.
    fn next_miss(&mut self, fill: &mut Fill) -> Option<u64> {
        while let Some(b) = fill.blocks.next() {
            let Some(hit) = self.cached_part(b, &fill.range, false) else {
                return Some(b);
            };
            fill.append(hit.as_slice())?;
        }
        None
    }

    async fn cached(&mut self, scheduler: Option<&IoScheduler>) -> Option<PhysicalReadResult> {
        let (mut fill, first) = match self.lookup(false)? {
            Lookup::Hit(result) => return Some(result),
            Lookup::Missing(fill, b) => (fill, b),
        };
        let mut missing = Some(first);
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
            fill.append(hit.as_slice().get(overlap(&span, &fill.range)?)?)?;
            if let Some(cache) = self.cache {
                cache.copy(key, hit.as_slice(), self.tier(b, self.size));
            }
            drop(hit);
            drop(grant);
            missing = self.next_miss(&mut fill);
        }
        fill.finish(self.size)
    }

    // A wider transfer requires both the entire second allocation and
    // incremental window credit. Otherwise retain the admitted read.
    fn expand<'s>(
        &self,
        scheduler: Option<&'s IoScheduler>,
    ) -> Option<(PhysicalRead, Expansion<'s>)> {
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
        let extra = (len as usize).checked_sub(self.request.read.len())?;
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
        let mut request = self.request.clone();
        request.read = ByteRead::range(span.start, len);
        Some((
            request,
            Expansion {
                _window: window,
                grant,
                block,
            },
        ))
    }

    // A failed optional widening falls back to the exact request.
    // A different object extent is terminal even for that request.
    fn expanded(
        &mut self,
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
        let req_align = self.request.read.alignment();
        let host_len = read.bytes.as_host_opt()?.len();
        if host_len != expansion.grant.bytes() {
            return None;
        }
        let span = self.block(expansion.block, self.size);
        let relative = overlap(&span, &range)?;
        let key = self.keys.key(expansion.block, self.size);
        let tier = self.tier(expansion.block, self.size);
        let block = read.bytes.unwrap_host();
        let out = if let Some(cache) = self.cache {
            let Ok(funded) = expansion.grant.attach_host(block) else {
                return None;
            };
            let out = if cache.has_accountant()
                || DetachPolicy::should_detach(relative.len(), funded.len())
            {
                ByteBuffer::copy_from_aligned(&funded.as_slice()[relative], req_align)
            } else {
                funded.slice_unaligned(relative).aligned(req_align)
            };
            if let Some((kv, cost)) = self.kv {
                maybe_enqueue_kv_block(kv, key, cost, funded.clone());
            }
            cache.store_funded(key, funded, tier);
            out
        } else if DetachPolicy::should_detach(relative.len(), block.len()) {
            let out = ByteBuffer::copy_from_aligned(&block.as_slice()[relative], req_align);
            if let Some((kv, cost)) = self.kv {
                maybe_enqueue_kv_block(kv, key, cost, block);
            }
            out
        } else {
            let Ok(funded) = expansion.grant.attach_host(block) else {
                return None;
            };
            let out = funded.slice_unaligned(relative).aligned(req_align);
            if let Some((kv, cost)) = self.kv {
                maybe_enqueue_kv_block(kv, key, cost, funded);
            }
            out
        };
        Some(Ok(PhysicalReadResult::new(
            BufferHandle::new_host(out),
            self.size,
        )))
    }

    fn publish(&mut self, read: PhysicalReadResult) -> SharedVortexResult<PhysicalReadResult> {
        read.check_extent(self.size)?;
        let size = self.size.or(read.object_len_bytes);
        if size == Some(u64::MAX) {
            return Err(Arc::new(vortex_err!("invalid object length")));
        }
        let Some(range) = self.request.read.response_range(size) else {
            return Ok(read);
        };
        let response_len = {
            let Some(host) = read.bytes.as_host_opt() else {
                return Err(Arc::new(vortex_err!("block read returned device memory")));
            };
            if !read.aligned_host(self.request.read) || host.len() as u64 != range.end - range.start
            {
                // Short or oversized responses belong to the scheduler's
                // failure path. Never seed a future hit from them.
                return Ok(read);
            }
            host.len()
        };
        if response_len == 0 {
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
        // An exact transfer can straddle two partial blocks. The first
        // ends at a block boundary, the last starts at one. Keep these
        // only in L1, never under a full-block key in the shared KV cache.
        let first = range.start / self.keys.block_size;
        let past = range.end.div_ceil(self.keys.block_size);

        struct PublishEntry {
            key: RuntimeBlockKey,
            piece: Piece,
            part: Range<usize>,
            tier: CacheTier,
            insert_l1: bool,
            detach: bool,
        }

        let allow_partial_zero_copy = self.cache.is_some_and(|cache| !cache.has_accountant());
        let should_detach_piece = |part_len: usize| {
            if part_len == response_len {
                false
            } else if !allow_partial_zero_copy {
                // Under a strict `HostMemoryAccountant`, each cached block/edge must own an
                // independent `ResidentBytesPermit` so evicting one block releases its exact
                // byte weight immediately instead of staying pinned by a surviving sibling slice.
                true
            } else {
                DetachPolicy::should_detach(part_len, response_len)
            }
        };

        let mut entries = Vec::new();
        let mut any_shared_l1 = false;
        for b in first..past {
            let span = self.block(b, size);
            let Some(part) = overlap(&range, &span) else {
                continue;
            };
            let key = self.keys.key(b, size);
            let tier = self.tier(b, size);
            if span.start < range.start || span.end > range.end {
                if past - first > 1
                    && let Some(cache) = self.cache
                {
                    let piece = if b == first {
                        Piece::Suffix
                    } else {
                        Piece::Prefix
                    };
                    if cache.should_insert_edge(&key, piece, part.len()) {
                        let detach = should_detach_piece(part.len());
                        any_shared_l1 |= !detach;
                        entries.push(PublishEntry {
                            key,
                            piece,
                            part,
                            tier,
                            insert_l1: true,
                            detach,
                        });
                    }
                }
                continue;
            }
            let insert_l1 = self.cache.is_some_and(|cache| !cache.contains(&key));
            if !insert_l1 && self.kv.is_none() {
                continue;
            }
            let detach = should_detach_piece(part.len());
            any_shared_l1 |= insert_l1 && !detach;
            entries.push(PublishEntry {
                key,
                piece: Piece::Full,
                part,
                tier,
                insert_l1,
                detach,
            });
        }

        if entries.is_empty() {
            return Ok(read);
        }

        // Copy sparse slices (`slice_len * 4 < response_len`) into independent allocations so
        // retaining them never pins a much larger response.
        if let Some(cache) = self.cache
            && let Some(host) = read.bytes.as_host_opt()
        {
            for entry in &entries {
                if entry.insert_l1 && entry.detach {
                    let slice = &host.as_slice()[entry.part.clone()];
                    if entry.piece == Piece::Full {
                        cache.copy(entry.key, slice, entry.tier);
                    } else {
                        cache.copy_edge(entry.key, entry.piece, slice, entry.tier);
                    }
                }
            }
        }

        // Zero-copy L1 fill when every non-detached piece is at least 25% of `response_len`.
        if any_shared_l1
            && let Some(cache) = self.cache
            && let Some(grant) = cache.reserve(response_len)
        {
            let req_align = self.request.read.alignment();
            let object_len_bytes = read.object_len_bytes;
            let host = read.bytes.unwrap_host();
            let funded = grant.attach_host(host).map_err(Arc::new)?;
            for entry in &entries {
                if entry.insert_l1 && !entry.detach {
                    let slice = funded.slice_unaligned(entry.part.clone());
                    cache.insert_funded((entry.key, entry.piece), slice, entry.tier);
                }
                if entry.piece == Piece::Full
                    && let Some((kv, cost)) = self.kv
                {
                    let slice = funded.slice_unaligned(entry.part.clone());
                    maybe_enqueue_kv_block(kv, entry.key, cost, slice);
                }
            }
            let out = funded.aligned(req_align);
            return Ok(PhysicalReadResult::new(
                BufferHandle::new_host(out),
                object_len_bytes,
            ));
        }

        if let Some(host) = read.bytes.as_host_opt() {
            for entry in &entries {
                if entry.insert_l1
                    && !entry.detach
                    && let Some(cache) = self.cache
                {
                    let slice = &host.as_slice()[entry.part.clone()];
                    if entry.piece == Piece::Full {
                        cache.copy(entry.key, slice, entry.tier);
                    } else {
                        cache.copy_edge(entry.key, entry.piece, slice, entry.tier);
                    }
                }
                if entry.piece == Piece::Full
                    && let Some((kv, cost)) = self.kv
                {
                    let slice = host.slice_unaligned(entry.part.clone());
                    maybe_enqueue_kv_block(kv, entry.key, cost, slice);
                }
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
        pr: &PhysicalRead,
    ) -> Option<SharedVortexResult<PhysicalReadResult>> {
        let mut plan = ReadThrough::new(self, pr, meta, block_size, Some(cache));
        // A synchronous lookup has no backend and can only inspect L1.
        if let Some(Lookup::Hit(hit)) = plan.lookup(meta.is_async) {
            return Some(Ok(hit));
        }
        if meta.is_async {
            return None;
        }
        let scheduler = self.scheduler.as_ref().and_then(Weak::upgrade);
        if let Some((request, extra)) = plan.expand(scheduler.as_deref())
            && let Some(response) = drv.execute_read_sync(&request)
            && let Some(result) = plan.expanded(response, extra)
        {
            return Some(result);
        }
        Some(
            drv.execute_read_sync(pr)?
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
            let mut plan = ReadThrough::new(self, &pr, meta, block_size, cache.as_deref());
            if plan.cache.is_none() && plan.kv.is_none() {
                return drv.execute_read_with_scheduler(pr, scheduler).await;
            }
            let local = self.scheduler.as_ref().and_then(Weak::upgrade);
            let scheduler = scheduler.or(local.as_deref());
            if let Some(hit) = plan.cached(scheduler).await {
                return Ok(hit);
            }
            if let Some((request, extra)) = plan.expand(scheduler)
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
