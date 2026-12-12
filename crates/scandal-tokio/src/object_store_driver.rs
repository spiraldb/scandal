//! `object_store::ObjectStore`-backed [`HostIoDriver`] for Tokio runtimes.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use futures::TryStreamExt;
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use object_store::path::Path as ObjectPath;
use object_store::{GetOptions, GetRange, GetResultPayload, ObjectStore, collect_bytes};
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use scandal::host::HostIoDriver;
use scandal::io::{ByteRead, IoScheduler, ObjectId, PhysicalRead, ReadResult};
use tokio::runtime::Handle as TokioHandle;
use tokio::time::Instant;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;
use vortex_error::{SharedVortexResult, vortex_err};

/// `object_store::ObjectStore`-backed [`HostIoDriver`] for S3, GCS, Azure, HTTP, and local FS.
pub struct ObjectStoreDriver {
    store: Arc<dyn ObjectStore>,
    paths: RwLock<FxHashMap<ObjectId, ObjectPath>>,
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
            paths: RwLock::new(FxHashMap::default()),
            runtime,
            total_gets: AtomicUsize::new(0),
            total_bytes: AtomicU64::new(0),
        }
    }

    /// Maps an [`ObjectId`] registered in `IoScheduler` to its [`ObjectPath`] in `ObjectStore`.
    pub fn register_path(&self, id: ObjectId, path: impl Into<ObjectPath>) {
        self.paths.write().insert(id, path.into());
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
    ) -> SharedVortexResult<ReadResult> {
        let path_opt = self.paths.read().get(&pr.object).cloned();
        let path = path_opt.unwrap_or_else(|| ObjectPath::from(pr.identity.location.as_ref()));
        self.total_gets.fetch_add(1, Ordering::AcqRel);
        let align = pr.read.alignment();
        let range = match pr.read {
            ByteRead::Range { offset, len, .. } => {
                GetRange::Bounded(offset..(offset + u64::from(len)))
            }
            ByteRead::Suffix { len } => GetRange::Suffix(u64::from(len)),
        };
        let opts = GetOptions {
            range: Some(range),
            ..GetOptions::default()
        };
        let dispatch = Instant::now();
        let mut result = self
            .store
            .get_opts(&path, opts)
            .await
            .map_err(|e| Arc::new(vortex_err!("{e}")))?;
        let obj_len = result.meta.size;
        let bytes = if let (Some(scheduler), GetResultPayload::Stream(stream)) =
            (scheduler, &mut result.payload)
        {
            // Response headers can arrive well before the first payload. Measure only nonempty
            // chunks, excluding the first chunk from the bytes timed between first and last.
            let expected = match pr.read {
                ByteRead::Range { offset, len, .. } => offset..offset + u64::from(len),
                ByteRead::Suffix { len } => obj_len.saturating_sub(u64::from(len))..obj_len,
            };
            let mut first = None;
            let mut last_ns = 0;
            let stream = stream.inspect_ok(|chunk| {
                if !chunk.is_empty() {
                    last_ns = u64::try_from(dispatch.elapsed().as_nanos()).unwrap_or(u64::MAX);
                    first.get_or_insert((last_ns, chunk.len()));
                }
            });
            let bytes = collect_bytes(stream, Some(result.range.end - result.range.start))
                .await
                .map_err(|e| Arc::new(vortex_err!("{e}")))?;
            if let Some((first_ns, first_len)) = first
                && result.range == expected
                && u64::try_from(bytes.len()).ok() == Some(expected.end - expected.start)
            {
                // Single-chunk responses supply RTT alone. EOF polling and alignment copies
                // must never be treated as payload transfer time.
                let remaining = u64::try_from(bytes.len() - first_len).unwrap_or(0);
                scheduler.observe_transfer_sample_ns(pr.object, 0, first_ns, last_ns, remaining);
            }
            bytes
        } else {
            // Preserve the object_store file fast path (one blocking read).
            result
                .bytes()
                .await
                .map_err(|e| Arc::new(vortex_err!("{e}")))?
        };
        self.total_bytes
            .fetch_add(u64::try_from(bytes.len()).unwrap_or(0), Ordering::AcqRel);
        Ok(ReadResult {
            bytes: BufferHandle::new_host(ByteBuffer::from(bytes).aligned(align)),
            object_len: Some(obj_len),
        })
    }
}

impl HostIoDriver for ObjectStoreDriver {
    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<ReadResult>> {
        self.execute_read_with_scheduler(pr, None)
    }

    fn execute_read_with_scheduler<'a>(
        &'a self,
        pr: PhysicalRead,
        scheduler: Option<&'a IoScheduler>,
    ) -> BoxFuture<'a, SharedVortexResult<ReadResult>> {
        Box::pin(self.fetch_result(pr, scheduler))
    }

    fn drive_sync(&self, scheduler: &IoScheduler, max_batch: usize) -> usize {
        let Some(handle) = &self.runtime else {
            return 0;
        };
        let mut reads = Vec::new();
        scheduler.take_reads(max_batch, &mut reads);
        let count = reads.len();
        if count == 0 {
            return 0;
        }
        let results: Vec<_> = handle.block_on(async {
            let mut futs: FuturesUnordered<_> = reads
                .into_iter()
                .map(|pr| {
                    let id = pr.id;
                    async move { (id, self.fetch_result(pr, Some(scheduler)).await) }
                })
                .collect();
            let mut done = Vec::with_capacity(count);
            while let Some(item) = futs.next().await {
                done.push(item);
            }
            done
        });
        for (id, res) in results {
            scheduler.complete(id, res);
        }
        count
    }

    fn unregister_object(&self, id: ObjectId) {
        let _ = self.unregister(id);
    }
}
