//! Optional `vortex-io` (`VortexReadAt` & `SegmentSource`) host I/O drivers (`#[cfg(feature = "vortex-io")]`).
//!
//! Bridges upstream `vortex-io` storage traits directly onto `scandal`'s sans-IO [`IoScheduler`]
//! via [`HostIoDriver`], preserving `BufferHandle` zero-copy across both `Host` CPU RAM and
//! `Device` GPU VRAM:
//! - [`VortexReadAtDriver`]: maps registered `ObjectId`s to `Arc<dyn VortexReadAt>` sources,
//!   forwarding `ByteRead::Range` and `ByteRead::Suffix` (via `VortexReadAt::size()`) directly to
//!   `VortexReadAt::read_at` without touching or bouncing device buffers.
//! - [`SegmentSourceDriver`]: implements the **one-`ObjectId`-per-`SegmentId`** pattern over an
//!   `Arc<dyn SegmentSource>` (`ObjectId -> SegmentId -> SegmentSource::request(SegmentId)`),
//!   enabling non-byte-range KV, RPC, or GPU-cached segment stores to flow through `IoScheduler`
//!   with zero byte-range coalescing overhead.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};

use futures::Stream;
use futures::future::BoxFuture;
use futures::stream::{self, FuturesUnordered, StreamExt};
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use vortex_error::{SharedVortexResult, vortex_err};
use vortex_io::segments::{SegmentId, SegmentSource};
use vortex_io::{ReadAtRequest, ReadAtStream, VortexReadAt};

use crate::host::{HostIoBatchStream, HostIoDriver};
use crate::io::{
    ByteRead, CoalesceConfig, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec, PhysicalRead,
    PhysicalReadId, ReadResult,
};

type RegisteredReader = (Arc<dyn VortexReadAt>, Option<u64>);

/// [`HostIoDriver`] backed by a table of `ObjectId -> Arc<dyn VortexReadAt>` sources.
///
/// Preserves the returned [`vortex_array::buffer::BufferHandle`] zero-copy — whether backed by
/// host `ByteBuffer` or GPU `DeviceBuffer`!
#[derive(Default)]
pub struct VortexReadAtDriver {
    readers: RwLock<FxHashMap<ObjectId, RegisteredReader>>,
    total_gets: AtomicUsize,
    total_bytes: AtomicU64,
}

impl fmt::Debug for VortexReadAtDriver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VortexReadAtDriver")
            .field("registered_objects", &self.readers.read().len())
            .field("total_gets", &self.total_gets())
            .field("total_bytes", &self.total_bytes())
            .finish()
    }
}

impl VortexReadAtDriver {
    /// Creates an empty `VortexReadAtDriver`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Binds an already-registered `ObjectId` (with optional known `byte_len`) to `reader`.
    pub fn insert(&self, id: ObjectId, reader: Arc<dyn VortexReadAt>, known_len: Option<u64>) {
        self.readers.write().insert(id, (reader, known_len));
    }

    /// Unregisters `id`, dropping its `Arc<dyn VortexReadAt>` outside the lock.
    pub fn unregister(&self, id: ObjectId) -> bool {
        let removed = self.readers.write().remove(&id);
        let was_present = removed.is_some();
        drop(removed);
        was_present
    }

    /// Registers `reader` on `scheduler` (translating `reader.coalesce_config()` & `reader.concurrency()`
    /// into an [`ObjectSpec`]) and binds the resulting `ObjectId` in this driver.
    pub fn register_on(
        &self,
        scheduler: &IoScheduler,
        name: &str,
        reader: Arc<dyn VortexReadAt>,
        known_len: Option<u64>,
    ) -> ObjectId {
        let coalesce = reader
            .coalesce_config()
            .map(|c| CoalesceConfig::new(c.distance, c.max_size));
        let concurrency = reader.concurrency().max(1);
        let id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique(name),
            concurrency,
            coalesce,
            known_len,
        ));
        self.insert(id, reader, known_len);
        id
    }

    /// Total `VortexReadAt::read_at` calls completed across all registered objects.
    #[must_use]
    pub fn total_gets(&self) -> usize {
        self.total_gets.load(Ordering::Acquire)
    }

    /// Total bytes delivered across all registered objects.
    #[must_use]
    pub fn total_bytes(&self) -> u64 {
        self.total_bytes.load(Ordering::Acquire)
    }
}

impl HostIoDriver for VortexReadAtDriver {
    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<ReadResult>> {
        let entry = self.readers.read().get(&pr.object).cloned();
        Box::pin(async move {
            let Some((reader, cached_len)) = entry else {
                return Err(Arc::new(vortex_err!(
                    "VortexReadAtDriver missing ObjectId {:?}",
                    pr.object
                )));
            };
            let align = pr.read.alignment();
            match pr.read {
                ByteRead::Range { offset, len, .. } => {
                    let length = usize::try_from(len).unwrap_or(0);
                    let handle = reader
                        .read_at(offset, length, align)
                        .await
                        .map_err(Arc::new)?;
                    let nbytes = u64::try_from(handle.len()).unwrap_or(0);
                    self.total_gets.fetch_add(1, Ordering::AcqRel);
                    self.total_bytes.fetch_add(nbytes, Ordering::AcqRel);
                    Ok(ReadResult::new(handle, cached_len))
                }
                ByteRead::Suffix { len } => {
                    let total_size = match cached_len {
                        Some(sz) => sz,
                        None => {
                            let sz = reader.size().await.map_err(Arc::new)?;
                            if let Some(slot) = self.readers.write().get_mut(&pr.object) {
                                slot.1 = Some(sz);
                            }
                            sz
                        }
                    };
                    let actual = u64::from(len).min(total_size);
                    let offset = total_size - actual;
                    let length = usize::try_from(actual).unwrap_or(0);
                    let handle = reader
                        .read_at(offset, length, align)
                        .await
                        .map_err(Arc::new)?;
                    let nbytes = u64::try_from(handle.len()).unwrap_or(0);
                    self.total_gets.fetch_add(1, Ordering::AcqRel);
                    self.total_bytes.fetch_add(nbytes, Ordering::AcqRel);
                    Ok(ReadResult::new(handle, Some(total_size)))
                }
            }
        })
    }

    fn execute_batch(self: Arc<Self>, reads: Vec<PhysicalRead>) -> HostIoBatchStream {
        if reads.is_empty() {
            return Box::pin(stream::empty());
        }
        if reads.len() == 1 {
            let Some(pr) = reads.into_iter().next() else {
                return Box::pin(stream::empty());
            };
            let id = pr.id;
            return Box::pin(stream::once(
                async move { (id, self.execute_read(pr).await) },
            ));
        }

        // Group `PhysicalRead`s by `ObjectId` so multi-range batches on the same file invoke
        // `VortexReadAt::read_ranges` once (1 `spawn_io` task instead of N per-read spawns).
        let mut groups: SmallVec<[(ObjectId, Vec<PhysicalRead>); 2]> = SmallVec::new();
        for pr in reads {
            if let Some((_, existing)) = groups.iter_mut().find(|(id, _)| *id == pr.object) {
                existing.push(pr);
            } else {
                let obj = pr.object;
                groups.push((obj, vec![pr]));
            }
        }

        type ResolvedGroup = (ObjectId, Option<RegisteredReader>, Vec<PhysicalRead>);
        let resolved: SmallVec<[ResolvedGroup; 2]> = {
            let guard = self.readers.read();
            groups
                .into_iter()
                .map(|(obj, grp)| (obj, guard.get(&obj).cloned(), grp))
                .collect()
        };

        let mut streams: Vec<HostIoBatchStream> = Vec::with_capacity(resolved.len());
        let mut fallback_prs: Vec<PhysicalRead> = Vec::new();
        let mut immediate_errs: Vec<(PhysicalReadId, SharedVortexResult<ReadResult>)> = Vec::new();

        for (obj_id, entry_opt, grp) in resolved {
            let Some((reader, cached_len)) = entry_opt else {
                let err = Arc::new(vortex_err!(
                    "VortexReadAtDriver missing ObjectId {:?}",
                    obj_id
                ));
                for pr in grp {
                    immediate_errs.push((pr.id, Err(Arc::clone(&err))));
                }
                continue;
            };

            if grp.len() == 1 {
                fallback_prs.extend(grp);
                continue;
            }

            let mut range_prs: Vec<(PhysicalRead, ReadAtRequest)> = Vec::with_capacity(grp.len());
            for pr in grp {
                let align = pr.read.alignment();
                match (pr.read, cached_len) {
                    (ByteRead::Range { offset, len, .. }, _) => {
                        let length = usize::try_from(len).unwrap_or(0);
                        range_prs.push((pr, ReadAtRequest::new(offset, length, align)));
                    }
                    (ByteRead::Suffix { len }, Some(total_size)) => {
                        let actual = u64::from(len).min(total_size);
                        let offset = total_size - actual;
                        let length = usize::try_from(actual).unwrap_or(0);
                        range_prs.push((pr, ReadAtRequest::new(offset, length, align)));
                    }
                    (ByteRead::Suffix { .. }, None) => {
                        fallback_prs.push(pr);
                    }
                }
            }

            if range_prs.len() <= 1 {
                for (pr, _) in range_prs {
                    fallback_prs.push(pr);
                }
                continue;
            }

            let mut id_lookup: RangeIdLookup = FxHashMap::default();
            let mut req_vec: Vec<ReadAtRequest> = Vec::with_capacity(range_prs.len());
            for (pr, req) in range_prs {
                id_lookup
                    .entry((req.offset, req.length, req.alignment.as_usize()))
                    .or_default()
                    .push((pr.id, cached_len));
                req_vec.push(req);
            }

            let raw = reader.read_ranges(Arc::from(req_vec));
            streams.push(Box::pin(ReadRangesBatchStream {
                raw,
                id_lookup,
                leftover: Vec::new(),
                raw_done: false,
                driver: Arc::clone(&self),
            }));
        }

        if !fallback_prs.is_empty() {
            let futs: FuturesUnordered<_> = fallback_prs
                .into_iter()
                .map(|pr| {
                    let driver = Arc::clone(&self);
                    let id = pr.id;
                    async move { (id, driver.execute_read(pr).await) }
                })
                .collect();
            streams.push(Box::pin(futs));
        }
        if !immediate_errs.is_empty() {
            streams.push(Box::pin(stream::iter(immediate_errs)));
        }

        match streams.len() {
            0 => Box::pin(stream::empty()),
            1 => streams.pop().unwrap_or_else(|| Box::pin(stream::empty())),
            _ => Box::pin(stream::select_all(streams)),
        }
    }

    fn drive_sync(&self, _scheduler: &IoScheduler, _max_batch: usize) -> usize {
        0
    }

    fn unregister_object(&self, id: ObjectId) {
        let _ = self.unregister(id);
    }
}

type RangeIdLookup = FxHashMap<(u64, usize, usize), SmallVec<[(PhysicalReadId, Option<u64>); 2]>>;

struct ReadRangesBatchStream {
    raw: ReadAtStream,
    id_lookup: RangeIdLookup,
    leftover: Vec<(PhysicalReadId, SharedVortexResult<ReadResult>)>,
    raw_done: bool,
    driver: Arc<VortexReadAtDriver>,
}

impl Stream for ReadRangesBatchStream {
    type Item = (PhysicalReadId, SharedVortexResult<ReadResult>);

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        while !this.raw_done {
            match this.raw.poll_next_unpin(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some((req, res))) => {
                    let key = (req.offset, req.length, req.alignment.as_usize());
                    let Some((id, obj_len)) = this.id_lookup.get_mut(&key).and_then(SmallVec::pop)
                    else {
                        continue;
                    };
                    let out = match res {
                        Ok(handle) => {
                            let nbytes = u64::try_from(handle.len()).unwrap_or(0);
                            this.driver.total_gets.fetch_add(1, Ordering::AcqRel);
                            this.driver.total_bytes.fetch_add(nbytes, Ordering::AcqRel);
                            Ok(ReadResult::new(handle, obj_len))
                        }
                        Err(err) => Err(Arc::new(err)),
                    };
                    return Poll::Ready(Some((id, out)));
                }
                Poll::Ready(None) => {
                    this.raw_done = true;
                    if this.id_lookup.values().any(|v| !v.is_empty()) {
                        let err = Arc::new(vortex_err!(
                            "VortexReadAt::read_ranges stream terminated early"
                        ));
                        for (_, mut ids) in this.id_lookup.drain() {
                            for (id, _) in ids.drain(..) {
                                this.leftover.push((id, Err(Arc::clone(&err))));
                            }
                        }
                    }
                }
            }
        }
        Poll::Ready(this.leftover.pop())
    }
}

type RegisteredSegment = (Arc<dyn SegmentSource>, SegmentId);

/// [`HostIoDriver`] bridging `vortex_io::segments::SegmentSource` via the **one-`ObjectId`-per-`SegmentId`**
/// pattern (`ObjectId -> (Arc<dyn SegmentSource>, SegmentId)`).
///
/// Distinct `ObjectId`s never coalesce inside `IoScheduler`, so non-byte-range KV/RPC/GPU segment
/// stores flow cleanly through `ReadBatch` and `LeafNode` without needing a special `Opaque` read enum!
#[derive(Default)]
pub struct SegmentSourceDriver {
    segments: RwLock<FxHashMap<ObjectId, RegisteredSegment>>,
    total_requests: AtomicUsize,
    total_bytes: AtomicU64,
}

impl fmt::Debug for SegmentSourceDriver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentSourceDriver")
            .field("registered_segments", &self.segments.read().len())
            .field("total_requests", &self.total_requests())
            .field("total_bytes", &self.total_bytes())
            .finish()
    }
}

impl SegmentSourceDriver {
    /// Creates an empty `SegmentSourceDriver`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Binds an already-registered `ObjectId` to `(source, segment_id)`.
    pub fn insert(
        &self,
        object_id: ObjectId,
        source: Arc<dyn SegmentSource>,
        segment_id: SegmentId,
    ) {
        self.segments
            .write()
            .insert(object_id, (source, segment_id));
    }

    /// Unregisters `object_id`, dropping its `Arc<dyn SegmentSource>` outside the lock.
    pub fn unregister(&self, object_id: ObjectId) -> bool {
        let removed = self.segments.write().remove(&object_id);
        let was_present = removed.is_some();
        drop(removed);
        was_present
    }

    /// Registers one `ObjectId` (`coalesce: None`) on `scheduler` for `(source, segment_id)` with
    /// optional `byte_len` and returns its `ObjectId`.
    pub fn register_segment(
        &self,
        scheduler: &IoScheduler,
        source_label: &str,
        source: Arc<dyn SegmentSource>,
        segment_id: SegmentId,
        byte_len: Option<u64>,
    ) -> ObjectId {
        let name = format!("{source_label}#seg{}", *segment_id);
        let object_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique(&name),
            16,
            None,
            byte_len,
        ));
        self.insert(object_id, source, segment_id);
        object_id
    }

    /// Total `SegmentSource::request` calls completed.
    #[must_use]
    pub fn total_requests(&self) -> usize {
        self.total_requests.load(Ordering::Acquire)
    }

    /// Total segment bytes delivered.
    #[must_use]
    pub fn total_bytes(&self) -> u64 {
        self.total_bytes.load(Ordering::Acquire)
    }
}

impl HostIoDriver for SegmentSourceDriver {
    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<ReadResult>> {
        let entry = self.segments.read().get(&pr.object).cloned();
        Box::pin(async move {
            let Some((source, seg_id)) = entry else {
                return Err(Arc::new(vortex_err!(
                    "SegmentSourceDriver missing ObjectId {:?}",
                    pr.object
                )));
            };
            let raw_handle = source.request(seg_id).await.map_err(Arc::new)?;
            let total_seg_len = u64::try_from(raw_handle.len()).unwrap_or(0);
            let align = pr.read.alignment();

            // Deliver full segment zero-copy when `0..raw_handle.len()`, or slice subrange cleanly!
            let sliced = match pr.read {
                ByteRead::Range { offset, len, .. } => {
                    let s = usize::try_from(offset).unwrap_or(0);
                    let e = s.saturating_add(usize::try_from(len).unwrap_or(0));
                    if s == 0 && e == raw_handle.len() {
                        raw_handle
                    } else if e <= raw_handle.len() {
                        raw_handle.slice(s..e)
                    } else {
                        return Err(Arc::new(vortex_err!(
                            "SegmentSourceDriver range {s}..{e} exceeds SegmentId({}) len {}",
                            *seg_id,
                            raw_handle.len()
                        )));
                    }
                }
                ByteRead::Suffix { len } => {
                    let l = usize::try_from(len).unwrap_or(0).min(raw_handle.len());
                    if l == raw_handle.len() {
                        raw_handle
                    } else {
                        raw_handle.slice((raw_handle.len() - l)..raw_handle.len())
                    }
                }
            };
            let aligned = if sliced.is_ptr_aligned(align) {
                sliced
            } else {
                sliced.ensure_aligned(align).map_err(Arc::new)?
            };
            let nbytes = u64::try_from(aligned.len()).unwrap_or(0);
            self.total_requests.fetch_add(1, Ordering::AcqRel);
            self.total_bytes.fetch_add(nbytes, Ordering::AcqRel);
            Ok(ReadResult::new(aligned, Some(total_seg_len)))
        })
    }

    fn drive_sync(&self, _scheduler: &IoScheduler, _max_batch: usize) -> usize {
        0
    }

    fn unregister_object(&self, id: ObjectId) {
        let _ = self.unregister(id);
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;
    use vortex_array::buffer::BufferHandle;
    use vortex_buffer::{Alignment, ByteBuffer};
    use vortex_error::VortexResult;

    use super::*;
    use crate::io::{IoLimits, Priority, ReadBatchBuilder, ReadBatchStep, ReadTarget};

    struct CountingReadAt {
        payload: ByteBuffer,
        read_at_calls: AtomicUsize,
        read_ranges_calls: AtomicUsize,
        truncate_after: Option<usize>,
    }

    impl VortexReadAt for CountingReadAt {
        fn concurrency(&self) -> usize {
            16
        }

        fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
            let len = self.payload.len() as u64;
            async move { Ok(len) }.boxed()
        }

        fn read_at(
            &self,
            offset: u64,
            length: usize,
            alignment: Alignment,
        ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
            self.read_at_calls.fetch_add(1, Ordering::Relaxed);
            self.payload.read_at(offset, length, alignment)
        }

        fn read_ranges(&self, requests: Arc<[ReadAtRequest]>) -> ReadAtStream {
            self.read_ranges_calls.fetch_add(1, Ordering::Relaxed);
            let payload = self.payload.clone();
            let limit = self.truncate_after.unwrap_or(requests.len());
            let items: Vec<_> = requests
                .iter()
                .copied()
                .take(limit)
                .map(|req| {
                    let s = usize::try_from(req.offset).unwrap_or(0);
                    let e = s + req.length;
                    let buf = BufferHandle::new_host(
                        payload.slice_unaligned(s..e).aligned(req.alignment),
                    );
                    (req, Ok(buf))
                })
                .collect();
            stream::iter(items).boxed()
        }
    }

    #[tokio::test]
    async fn execute_batch_groups_same_object_ranges_into_one_read_ranges_call() {
        let bytes: Vec<u8> = (0u8..=255).collect();
        let reader = Arc::new(CountingReadAt {
            payload: ByteBuffer::copy_from(&bytes),
            read_at_calls: AtomicUsize::new(0),
            read_ranges_calls: AtomicUsize::new(0),
            truncate_after: None,
        });

        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let driver = Arc::new(VortexReadAtDriver::new());
        let obj = driver.register_on(
            &scheduler,
            "counted.vortex",
            Arc::clone(&reader) as Arc<dyn VortexReadAt>,
            Some(bytes.len() as u64),
        );

        let scope = scheduler.scope();
        let mut session = scheduler.session(&scope);
        let mut builder = ReadBatchBuilder::with_capacity(4);
        let s0 = builder.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 16)));
        let s1 = builder.add_fetch(ReadTarget::new(obj, ByteRead::range(64, 24)));
        let s2 = builder.add_fetch(ReadTarget::new(obj, ByteRead::range(128, 32)));
        let s3 = builder.add_fetch(ReadTarget::new(obj, ByteRead::suffix(20)));
        let batch = builder.submit_into(&mut session, Priority::Demand);
        scheduler.flush(&mut session, Some(&scope));

        let mut reads = Vec::new();
        assert_eq!(scheduler.take_reads(32, &mut reads), 4);

        let completions: Vec<_> = Arc::clone(&driver).execute_batch(reads).collect().await;
        assert_eq!(completions.len(), 4);
        assert_eq!(reader.read_ranges_calls.load(Ordering::Relaxed), 1);
        assert_eq!(reader.read_at_calls.load(Ordering::Relaxed), 0);

        for (id, res) in completions {
            scheduler.complete(id, res);
        }
        let ReadBatchStep::Ready(Ok(bufs)) = batch.poll() else {
            unreachable!("expected ReadBatch to be Ready(Ok(..))");
        };
        assert_eq!(bufs[s0.0 as usize].as_host().as_ref(), &bytes[0..16]);
        assert_eq!(bufs[s1.0 as usize].as_host().as_ref(), &bytes[64..88]);
        assert_eq!(bufs[s2.0 as usize].as_host().as_ref(), &bytes[128..160]);
        assert_eq!(bufs[s3.0 as usize].as_host().as_ref(), &bytes[236..256]);
    }

    #[tokio::test]
    async fn execute_batch_completes_leftovers_with_error_if_read_ranges_terminates_early() {
        let bytes: Vec<u8> = (0u8..=255).collect();
        let reader = Arc::new(CountingReadAt {
            payload: ByteBuffer::copy_from(&bytes),
            read_at_calls: AtomicUsize::new(0),
            read_ranges_calls: AtomicUsize::new(0),
            truncate_after: Some(1),
        });

        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let driver = Arc::new(VortexReadAtDriver::new());
        let obj = driver.register_on(
            &scheduler,
            "truncated.vortex",
            Arc::clone(&reader) as Arc<dyn VortexReadAt>,
            Some(bytes.len() as u64),
        );

        let scope = scheduler.scope();
        let mut session = scheduler.session(&scope);
        let mut builder = ReadBatchBuilder::with_capacity(3);
        builder.add_fetch(ReadTarget::new(obj, ByteRead::range(0, 16)));
        builder.add_fetch(ReadTarget::new(obj, ByteRead::range(64, 16)));
        builder.add_fetch(ReadTarget::new(obj, ByteRead::range(128, 16)));
        let batch = builder.submit_into(&mut session, Priority::Demand);
        scheduler.flush(&mut session, Some(&scope));

        let mut reads = Vec::new();
        assert_eq!(scheduler.take_reads(32, &mut reads), 3);

        let completions: Vec<_> = Arc::clone(&driver).execute_batch(reads).collect().await;
        assert_eq!(completions.len(), 3);
        assert_eq!(completions.iter().filter(|(_, r)| r.is_ok()).count(), 1);
        assert_eq!(completions.iter().filter(|(_, r)| r.is_err()).count(), 2);

        for (id, res) in completions {
            scheduler.complete(id, res);
        }
        assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
    }
}
