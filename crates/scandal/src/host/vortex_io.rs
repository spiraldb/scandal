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
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use futures::future::BoxFuture;
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use vortex_error::{SharedVortexResult, vortex_err};
use vortex_io::VortexReadAt;
use vortex_io::segments::{SegmentId, SegmentSource};

use crate::host::HostIoDriver;
use crate::io::{
    ByteRead, CoalesceConfig, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec, PhysicalRead,
    ReadResult,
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

    /// Registers `reader` on `scheduler` (translating `reader.coalesce_config()` & `reader.concurrency()`
    /// into an [`ObjectSpec`]) and binds the resulting `ObjectId` in this driver.
    pub fn register_on(
        &self,
        scheduler: &IoScheduler,
        name: &str,
        reader: Arc<dyn VortexReadAt>,
        known_len: Option<u64>,
    ) -> ObjectId {
        let coalesce = reader.coalesce_config().map(|c| {
            let cfg = CoalesceConfig::new(c.distance, c.max_size);
            if c.distance >= 512 * 1024 {
                cfg.with_unconditional_gap(128 * 1024)
            } else {
                cfg
            }
        });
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

    fn drive_sync(&self, _scheduler: &IoScheduler, _max_batch: usize) -> usize {
        0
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
}
