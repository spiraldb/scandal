//! Block-aligned [`S3FifoCache`](crate::budget::S3FifoCache) read-through helpers for [`RuntimeIoRouter`].

use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer, ByteBufferMut};
use vortex_error::{SharedVortexResult, vortex_err};

use crate::budget::{CacheTier, PinnedKind};
use crate::host::HostIoDriver;
use crate::io::{ByteRead, PhysicalRead, ReadResult};

use super::router::{RegisteredObjectMeta, RuntimeBlockCache, RuntimeIoRouter};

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
                            let _ = cache.insert((obj, b), blk_buf.clone(), blk_buf.len(), tier);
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
        cache: Arc<RuntimeBlockCache>,
        block_size: u64,
        meta: RegisteredObjectMeta,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<ReadResult>> {
        let obj = pr.object;
        Box::pin(async move {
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
