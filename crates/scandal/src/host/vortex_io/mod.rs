//! Optional `vortex-io` (`VortexReadAt`) host I/O driver (`#[cfg(feature = "vortex-io")]`).
//!
//! Bridges upstream `vortex-io` storage traits directly onto `scandal`'s sans-IO [`IoScheduler`]
//! via [`HostIoDriver`], preserving `BufferHandle` zero-copy across both `Host` CPU RAM and
//! `Device` GPU VRAM:
//! - [`VortexReadAtDriver`]: maps registered `ObjectId`s to `Arc<dyn VortexReadAt>` sources,
//!   forwarding `ByteRead::Range` and `ByteRead::Suffix` (via `VortexReadAt::size()`) directly to
//!   `VortexReadAt::read_at` without touching or bouncing device buffers.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use futures::future::BoxFuture;
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use vortex_error::{SharedVortexResult, vortex_err};
use vortex_io::VortexReadAt;

use crate::host::HostIoDriver;
use crate::io::{
    ByteRead, CoalesceConfig, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec, PhysicalRead,
    PhysicalReadResult,
};
use crate::kernel::ObjectLatencyProfile;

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
    ///
    /// The object's [`ObjectLatencyProfile`] comes from [`Self::latency_profile_for`], not from
    /// the copied coalesce distance. A caller that knows where the bytes live (e.g. the
    /// object-store URL scheme) should use [`Self::register_with_profile`] instead, because
    /// `ObjectStoreReadAt` reports the object-storage preset even over a local filesystem.
    pub fn register_on(
        &self,
        scheduler: &IoScheduler,
        name: &str,
        reader: Arc<dyn VortexReadAt>,
        known_len: Option<u64>,
    ) -> ObjectId {
        let profile = Self::latency_profile_for(reader.as_ref());
        self.register_with_profile(scheduler, name, reader, known_len, profile)
    }

    /// Like [`Self::register_on`], but with an explicit [`ObjectLatencyProfile`] for the
    /// storage tier, which drives the adaptive late-materialization gate and run-ahead probing.
    pub fn register_with_profile(
        &self,
        scheduler: &IoScheduler,
        name: &str,
        reader: Arc<dyn VortexReadAt>,
        known_len: Option<u64>,
        profile: ObjectLatencyProfile,
    ) -> ObjectId {
        let local_file = vortex_io::CoalesceConfig::file();
        let coalesce = reader.coalesce_config().map(|c| {
            if c.distance < 256 * 1024
                || (c.distance == local_file.distance && c.max_size == local_file.max_size)
            {
                CoalesceConfig::nvme()
            } else {
                CoalesceConfig::new(c.distance, c.max_size)
            }
        });
        let concurrency = reader.concurrency().max(1);
        let spec = ObjectSpec::new(
            ObjectIdentity::unique(name),
            concurrency,
            coalesce,
            known_len,
        )
        .with_latency_profile(profile);
        let id = scheduler.register(spec);
        self.insert(id, reader, known_len);
        id
    }

    /// Best-effort [`ObjectLatencyProfile`] for a reader whose storage tier the caller does not
    /// know. `VortexReadAt` exposes no storage kind, so this keys on upstream's coalesce presets:
    /// - [`vortex_io::CoalesceConfig::file`] (`FileReadAt`) -> [`ObjectLatencyProfile::nvme`].
    ///   Its 1 MiB distance must not be read as object storage.
    /// - Anything else -> [`ObjectLatencyProfile::infer_from_coalesce`], so the
    ///   [`vortex_io::CoalesceConfig::object_storage`] preset stays a `30 ms` object store and a
    ///   reader without a coalesce config is treated as in-memory.
    #[must_use]
    pub fn latency_profile_for(reader: &dyn VortexReadAt) -> ObjectLatencyProfile {
        let local_file = vortex_io::CoalesceConfig::file();
        match reader.coalesce_config() {
            Some(c) if c.distance == local_file.distance && c.max_size == local_file.max_size => {
                ObjectLatencyProfile::nvme()
            }
            other => ObjectLatencyProfile::infer_from_coalesce(
                other.map(|c| CoalesceConfig::new(c.distance, c.max_size)),
            ),
        }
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
    ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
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
                ByteRead::Range {
                    byte_offset: offset,
                    len_bytes: len,
                    ..
                } => {
                    let length = usize::try_from(len).unwrap_or(0);
                    let handle = reader
                        .read_at(offset, length, align)
                        .await
                        .map_err(Arc::new)?;
                    let nbytes = u64::try_from(handle.len()).unwrap_or(0);
                    self.total_gets.fetch_add(1, Ordering::AcqRel);
                    self.total_bytes.fetch_add(nbytes, Ordering::AcqRel);
                    Ok(PhysicalReadResult::new(handle, cached_len))
                }
                ByteRead::Suffix { len_bytes: len } => {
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
                    Ok(PhysicalReadResult::new(handle, Some(total_size)))
                }
            }
        })
    }

    fn drive_sync(
        &self,
        _scheduler: &IoScheduler,
        _max_batch: usize,
    ) -> vortex_error::VortexResult<usize> {
        Ok(0)
    }

    fn unregister_object(&self, id: ObjectId) {
        let _ = self.unregister(id);
    }
}

#[cfg(test)]
mod tests;
