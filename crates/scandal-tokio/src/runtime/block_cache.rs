//! Block-aligned [`S3FifoCache`](crate::budget::S3FifoCache) read-through helpers for [`RuntimeIoRouter`].

use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer, ByteBufferMut};
use vortex_error::{SharedVortexResult, vortex_err};

use scandal::budget::{CacheTier, PinnedKind};
use scandal::cache::{
    CacheLookupCtx, CacheNamespace, CacheStoreCandidate, CacheWritePayload, CanonicalFingerprint,
    ScanKvCache,
};
use scandal::host::HostIoDriver;
use scandal::io::{ByteRead, IoScheduler, ObjectIdentity, PhysicalRead, ReadResult};

use super::router::{RegisteredObjectMeta, RuntimeBlockCache, RuntimeBlockKey, RuntimeIoRouter};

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
        let obj = pr.object;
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

        let keys = BlockKeys::new(&pr.identity, meta.generation, block_size);
        if !drv_is_sync {
            // Async driver (`ObjectStoreDriver`, etc.): probe non-mutatingly first so cold/partial
            // misses return `None` immediately without double-counting `misses` or `hits` when
            // `SharedIoPump` dispatches `execute_read`.
            if b_first != b_last && !(b_first..=b_last).all(|b| cache.contains(&keys.key(b))) {
                return None;
            }
            let mut blocks: Vec<Option<ByteBuffer>> = Vec::with_capacity(block_count);
            for b in b_first..=b_last {
                let hit = cache.get_if_present(&keys.key(b))?;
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
            if let Some(hit) = cache.get(&keys.key(b)) {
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
                let mut fetch_pr = pr.clone();
                fetch_pr.read = ByteRead::range_aligned(fetch_start, fetch_len, Alignment::new(1));
                let res = drv.execute_read_sync(fetch_pr)?;
                return Some(res.and_then(|fetched_res| {
                    let eff_size = meta.known_size.or(fetched_res.object_len);
                    if meta.known_size.is_none()
                        && let Some(sz) = eff_size
                    {
                        self.record_known_size(obj, meta.generation, sz);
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
                                fetched_buf.slice_unaligned(s..e)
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
                            let _ = cache.insert(keys.key(b), blk_buf.clone(), blk_buf.len(), tier);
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
        drv.execute_read_sync(pr)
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
        let obj = pr.object;
        let drv_is_sync = drv.is_synchronous();
        let object_rtt_ns = self.resolve_object_rtt_ns(&pr, drv_is_sync);
        Box::pin(async move {
            let keys = BlockKeys::new(&pr.identity, meta.generation, block_size);
            let kv_opt = self.kv_cache.as_ref().filter(|_| keys.shared.is_some());
            if cache.is_none() && kv_opt.is_none() {
                return drv.execute_read_with_scheduler(pr, scheduler).await;
            }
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
                let res = drv
                    .execute_read_with_scheduler(pr.clone(), scheduler)
                    .await?;
                if let Some(sz) = res.object_len {
                    self.record_known_size(obj, meta.generation, sz);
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
                                let e = usize::try_from(blk_e - start).unwrap_or(0).min(host.len());
                                if s < e {
                                    let blk_buf = if host.len() > (e - s).saturating_mul(2) {
                                        ByteBuffer::copy_from(&host.as_slice()[s..e])
                                    } else {
                                        host.slice_unaligned(s..e)
                                    };
                                    let key = keys.key(b);
                                    if let Some(l1) = &cache {
                                        let tier = if sz <= block_size || b == tail_b {
                                            CacheTier::Pinned(PinnedKind::Footer)
                                        } else {
                                            CacheTier::Data
                                        };
                                        let _ =
                                            l1.insert(key, blk_buf.clone(), blk_buf.len(), tier);
                                    }
                                    if let Some((kv, _)) = kv_opt
                                        && !(cache.is_some() && kv.is_in_memory())
                                    {
                                        maybe_enqueue_kv_block(kv, key, object_rtt_ns, &blk_buf);
                                    }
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

            for b in b_first..=b_last {
                let l1_hit = cache.as_ref().and_then(|l1| l1.get(&keys.key(b)));
                blocks.push(l1_hit);
            }

            // Tier-0 (`CacheNamespace::Block`) probe in `ScanKvCache` on L1 RAM misses before
            // issuing physical `ObjectStore` / `HostIoDriver` reads.
            if let Some((kv, _)) = kv_opt {
                let lookup_ctx = CacheLookupCtx {
                    namespace: CacheNamespace::Block,
                    object_rtt_ns,
                    row_count: 0,
                    has_version_token: true,
                };
                if kv.should_lookup(&lookup_ctx) {
                    let tail_block = meta.known_size.map(|sz| sz.saturating_sub(1) / block_size);
                    for (slot_idx, slot_opt) in blocks.iter_mut().enumerate() {
                        if slot_opt.is_some() {
                            continue;
                        }
                        let b = b_first + (slot_idx as u64);
                        let key = keys.key(b);
                        let RuntimeBlockKey::Versioned(bkey) = key else {
                            continue;
                        };
                        if let Some(hit_buf) = kv.get_single_flight(bkey).await
                            && is_valid_kv_block_hit(&hit_buf, b, block_size, meta.known_size)
                        {
                            if let Some(l1) = &cache
                                && should_cache_block(&hit_buf, b, block_size, meta.known_size)
                            {
                                let tier = if meta.known_size.is_some_and(|sz| sz <= block_size)
                                    || tail_block == Some(b)
                                {
                                    CacheTier::Pinned(PinnedKind::Footer)
                                } else {
                                    CacheTier::Data
                                };
                                let _ = l1.insert(key, hit_buf.clone(), hit_buf.len(), tier);
                            }
                            *slot_opt = Some(hit_buf);
                        }
                    }
                }
            }

            let mut first_miss: Option<u64> = None;
            let mut last_miss: Option<u64> = None;
            for (slot_idx, slot_opt) in blocks.iter().enumerate() {
                if slot_opt.is_none() {
                    let b = b_first + (slot_idx as u64);
                    if first_miss.is_none() {
                        first_miss = Some(b);
                    }
                    last_miss = Some(b);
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
                    return drv.execute_read_with_scheduler(pr, scheduler).await;
                };
                let mut fetch_pr = pr.clone();
                fetch_pr.read = ByteRead::range_aligned(fetch_start, fetch_len, Alignment::new(1));
                let fetched_res = drv.execute_read_with_scheduler(fetch_pr, scheduler).await?;
                if effective_size.is_none()
                    && let Some(sz) = fetched_res.object_len
                {
                    effective_size = Some(sz);
                    self.record_known_size(obj, meta.generation, sz);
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
                            fetched_buf.slice_unaligned(s..e)
                        }
                    };
                    if should_cache_block(&blk_buf, b, block_size, effective_size) {
                        let key = keys.key(b);
                        if let Some(l1) = &cache {
                            let tier = if effective_size.is_some_and(|sz| sz <= block_size)
                                || tail_block == Some(b)
                            {
                                CacheTier::Pinned(PinnedKind::Footer)
                            } else {
                                CacheTier::Data
                            };
                            let _ = l1.insert(key, blk_buf.clone(), blk_buf.len(), tier);
                        }
                        if let Some((kv, _)) = kv_opt {
                            maybe_enqueue_kv_block(kv, key, object_rtt_ns, &blk_buf);
                        }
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
        })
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
        let Some(blk) = &blocks[0] else {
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
        let out_buf = blk.slice_unaligned(rel_s..rel_e).aligned(req_alignment);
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

fn is_valid_kv_block_hit(
    blk_buf: &ByteBuffer,
    b: u64,
    block_size: u64,
    known_size: Option<u64>,
) -> bool {
    should_cache_block(blk_buf, b, block_size, known_size)
}

fn maybe_enqueue_kv_block(
    kv: &ScanKvCache,
    key: RuntimeBlockKey,
    object_rtt_ns: u64,
    blk_buf: &ByteBuffer,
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
    let cloned = blk_buf.clone();
    let _ = kv.maybe_enqueue_write(&candidate, move || CacheWritePayload::Raw(cloned));
}
