//! `object_store::ObjectStore`-backed [`HostIoDriver`] for Tokio runtimes.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use futures::TryStreamExt;
use futures::future::BoxFuture;
use object_store::path::Path as ObjectPath;
use object_store::{GetOptions, GetRange, GetResult, GetResultPayload, ObjectMeta, ObjectStore};
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use scandal::host::HostIoDriver;
#[cfg(not(target_arch = "wasm32"))]
use scandal::host::LocalFileDriver;
use scandal::io::{ByteRead, IoScheduler, ObjectId, PhysicalRead, PhysicalReadResult};
use tokio::runtime::Handle as TokioHandle;
use tokio::time::Instant;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{ByteBuffer, ByteBufferMut};
use vortex_error::{SharedVortexResult, vortex_err};

/// Backend conditions for reads of a particular object snapshot. An opaque
/// cache token alone never implies a backend version or an ETag.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectRevision {
    if_match: Option<String>,
    version: Option<String>,
    size: u64,
}

impl ObjectRevision {
    /// Modification times and length alone cannot identify a revision.
    #[must_use]
    pub fn from_meta(meta: &ObjectMeta) -> Option<Self> {
        let if_match = meta.e_tag.as_ref().filter(|s| !s.is_empty()).cloned();
        let version = meta.version.as_ref().filter(|s| !s.is_empty()).cloned();
        (if_match.is_some() || version.is_some()).then_some(Self {
            if_match,
            version,
            size: meta.size,
        })
    }

    /// Length-prefix the ETag because both identifiers can contain delimiters.
    #[must_use]
    pub fn cache_token(&self) -> Arc<str> {
        let tag = self.if_match.as_deref().unwrap_or_default();
        let version = self.version.as_deref().unwrap_or_default();
        format!("{}:{}:{tag}{version}", self.size, tag.len()).into()
    }

    fn matches(&self, meta: &ObjectMeta) -> bool {
        self.size == meta.size
            && (self.if_match.is_none() || self.if_match == meta.e_tag)
            && (self.version.is_none() || self.version == meta.version)
    }
}

#[derive(Clone)]
struct StorePath {
    path: ObjectPath,
    revision: Option<Arc<ObjectRevision>>,
}

/// `object_store::ObjectStore`-backed [`HostIoDriver`] for S3, GCS, Azure, HTTP, and local FS.
///
/// A returned local file is read synchronously in the receiving poll.
/// This can block the polling thread during the positional read. No
/// detached payload task survives cancellation of the returned future.
pub struct ObjectStoreDriver {
    store: Arc<dyn ObjectStore>,
    require_registration: bool,
    paths: RwLock<FxHashMap<ObjectId, StorePath>>,
    runtime: Option<TokioHandle>,
    total_gets: AtomicUsize,
    total_bytes: AtomicU64,
}

impl fmt::Debug for ObjectStoreDriver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectStoreDriver")
            .field("total_gets", &self.total_gets.load(Ordering::Relaxed))
            .field("total_bytes", &self.total_bytes.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl ObjectStoreDriver {
    /// Creates an `ObjectStoreDriver` over `store` (`runtime` is optional and used only by `drive_sync`).
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, runtime: Option<TokioHandle>) -> Self {
        Self {
            store,
            require_registration: false,
            paths: RwLock::new(FxHashMap::default()),
            runtime,
            total_gets: AtomicUsize::new(0),
            total_bytes: AtomicU64::new(0),
        }
    }

    /// A router may retire an object between dispatch and the first poll.
    /// Never turn a lost mapping into an unconditional read.
    pub(crate) fn routed(store: Arc<dyn ObjectStore>, runtime: Option<TokioHandle>) -> Self {
        Self {
            require_registration: true,
            ..Self::new(store, runtime)
        }
    }

    /// Maps an [`ObjectId`] registered in `IoScheduler` to its [`ObjectPath`] in `ObjectStore`.
    pub fn register_path(&self, id: ObjectId, path: impl Into<ObjectPath>) {
        self.register_path_with_revision(id, path.into(), None);
    }

    /// Apply the same snapshot conditions to every range and suffix GET.
    pub fn register_path_with_revision(
        &self,
        id: ObjectId,
        path: ObjectPath,
        revision: Option<Arc<ObjectRevision>>,
    ) {
        self.paths.write().insert(id, StorePath { path, revision });
    }

    /// Unregisters the [`ObjectPath`] mapping for `id`.
    pub fn unregister(&self, id: ObjectId) -> bool {
        let removed = self.paths.write().remove(&id);
        let was_present = removed.is_some();
        drop(removed);
        was_present
    }

    /// Number of [`ObjectId`] path mappings currently registered on this store driver.
    #[must_use]
    pub fn registered_count(&self) -> usize {
        self.paths.read().len()
    }

    /// Returns total GETs executed against the underlying `ObjectStore`.
    #[must_use]
    pub fn total_gets(&self) -> usize {
        self.total_gets.load(Ordering::Acquire)
    }

    /// Returns total bytes fetched from the underlying `ObjectStore`.
    #[must_use]
    pub fn total_bytes(&self) -> u64 {
        self.total_bytes.load(Ordering::Acquire)
    }

    async fn fetch_result(
        &self,
        pr: PhysicalRead,
        scheduler: Option<&IoScheduler>,
    ) -> SharedVortexResult<PhysicalReadResult> {
        let path_opt = self.paths.read().get(&pr.object).cloned();
        // A retired scoped route must never fall back to an unconditional GET.
        // Standalone drivers can still use unscoped locations without registration.
        if path_opt.is_none() && (self.require_registration || !pr.identity.scope.is_empty()) {
            return Err(Arc::new(vortex_err!(
                "object store route is no longer registered"
            )));
        }
        let StorePath { path, revision } = path_opt.unwrap_or_else(|| StorePath {
            path: ObjectPath::from(pr.identity.location.as_ref()),
            revision: None,
        });
        self.total_gets.fetch_add(1, Ordering::AcqRel);
        let range = match pr.read {
            ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                ..
            } => GetRange::Bounded(offset..offset.saturating_add(u64::from(len))),
            ByteRead::Suffix { len_bytes: len } => GetRange::Suffix(u64::from(len)),
        };
        let opts = GetOptions {
            range: Some(range),
            if_match: revision.as_ref().and_then(|r| r.if_match.clone()),
            version: revision.as_ref().and_then(|r| r.version.clone()),
            ..GetOptions::default()
        };
        let dispatch = Instant::now();
        let result = self
            .store
            .get_opts(&path, opts)
            .await
            .map_err(|e| Arc::new(vortex_err!("{e}")))?;
        // Some stores ignore GET conditions. Check before returning any bytes
        // to the scheduler or publishing a cache block under the original key.
        if revision.as_ref().is_some_and(|r| !r.matches(&result.meta)) {
            return Err(Arc::new(vortex_err!("object revision changed for {path}")));
        }
        self.receive(&pr, scheduler, dispatch, result).await
    }

    async fn receive(
        &self,
        pr: &PhysicalRead,
        scheduler: Option<&IoScheduler>,
        dispatch: Instant,
        result: GetResult,
    ) -> SharedVortexResult<PhysicalReadResult> {
        let obj_len = result.meta.size;
        let align = pr.read.alignment();
        let expected = pr
            .read
            .response_range(Some(obj_len))
            .ok_or_else(|| Arc::new(vortex_err!("missing object extent")))?;
        let range = result.range;
        if range.start != expected.start
            || range.end < range.start
            || range.end > expected.end
            || (matches!(pr.read, ByteRead::Suffix { .. }) && range != expected)
        {
            return Err(Arc::new(vortex_err!(
                "unexpected object store range {range:?} for {expected:?}"
            )));
        }
        let len =
            usize::try_from(range.end - range.start).map_err(|e| Arc::new(vortex_err!("{e}")))?;
        let bytes = match result.payload {
            #[cfg(not(target_arch = "wasm32"))]
            GetResultPayload::File(file, _) => {
                // GetResult::bytes detaches a blocking operation from its
                // future. Keep the file and the transfer in the same poll
                // as the caller's acknowledgement and expansion window.
                LocalFileDriver::read_at(&file, range.start, len, align)?
            }
            GetResultPayload::Stream(mut stream) => {
                let mut first = None;
                let mut last_ns = 0;
                let mut full = None;
                let mut parts = None;
                let mut remaining = len;
                while let Some(chunk) = stream
                    .try_next()
                    .await
                    .map_err(|e| Arc::new(vortex_err!("{e}")))?
                {
                    if chunk.is_empty() {
                        continue;
                    }
                    remaining = remaining.checked_sub(chunk.len()).ok_or_else(|| {
                        Arc::new(vortex_err!("object payload exceeds response range"))
                    })?;
                    if scheduler.is_some() {
                        last_ns = u64::try_from(dispatch.elapsed().as_nanos()).unwrap_or(u64::MAX);
                        first.get_or_insert((last_ns, chunk.len()));
                    }
                    if chunk.len() == len {
                        full = Some(ByteBuffer::from(chunk).aligned(align));
                    } else {
                        parts
                            .get_or_insert_with(|| ByteBufferMut::with_capacity_aligned(len, align))
                            .extend_from_slice(&chunk);
                    }
                }
                if remaining != 0 {
                    return Err(Arc::new(vortex_err!(
                        "object payload shorter than response range"
                    )));
                }
                if let (Some(scheduler), Some((first_ns, first_len))) = (scheduler, first)
                    && range == expected
                {
                    scheduler.observe_transfer_sample_ns(
                        pr.object,
                        0,
                        first_ns,
                        last_ns,
                        (len - first_len) as u64,
                    );
                }
                full.unwrap_or_else(|| {
                    parts
                        .unwrap_or_else(|| ByteBufferMut::empty_aligned(align))
                        .freeze()
                })
            }
        };
        self.total_bytes
            .fetch_add(u64::try_from(bytes.len()).unwrap_or(0), Ordering::AcqRel);
        Ok(PhysicalReadResult {
            bytes: BufferHandle::new_host(bytes),
            object_len_bytes: Some(obj_len),
        })
    }
}

impl HostIoDriver for ObjectStoreDriver {
    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
        self.execute_read_with_scheduler(pr, None)
    }

    fn execute_read_with_scheduler<'a>(
        &'a self,
        pr: PhysicalRead,
        scheduler: Option<&'a IoScheduler>,
    ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
        Box::pin(self.fetch_result(pr, scheduler))
    }

    fn drive_sync(&self, scheduler: &IoScheduler, max_batch: usize) -> usize {
        let Some(handle) = &self.runtime else {
            return 0;
        };
        handle.block_on(
            scheduler.drive_reads(max_batch, |read| self.fetch_result(read, Some(scheduler))),
        )
    }

    fn unregister_object(&self, id: ObjectId) {
        let _ = self.unregister(id);
    }
}

#[cfg(test)]
#[cfg(not(target_arch = "wasm32"))]
mod tests;
