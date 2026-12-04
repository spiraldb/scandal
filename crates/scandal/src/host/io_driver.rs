//! Pluggable sans-IO -> host storage driver bridge (`HostIoDriver`, `MemoryObjectDriver`, `ObjectStoreDriver`).

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use object_store::path::Path as ObjectPath;
use object_store::{GetOptions, GetRange, ObjectStore};
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;
use vortex_error::{SharedVortexResult, vortex_err};

use crate::io::{ByteRead, IoScheduler, ObjectId, PhysicalRead, ReadResult};

/// Host I/O execution adapter bridging `scandal`'s sans-IO [`IoScheduler`] to async or blocking storage.
pub trait HostIoDriver: Send + Sync + fmt::Debug + 'static {
    /// Drains up to `max_batch` queued [`PhysicalRead`]s from `scheduler` and completes them synchronously.
    /// Returns the number of physical reads completed.
    fn drive_sync(&self, scheduler: &IoScheduler, max_batch: usize) -> usize;

    /// Drains up to `max_batch` queued [`PhysicalRead`]s from `scheduler` and completes them asynchronously.
    /// Returns the number of physical reads completed.
    fn drive_async<'a>(
        &'a self,
        scheduler: &'a Arc<IoScheduler>,
        max_batch: usize,
    ) -> BoxFuture<'a, usize>;
}

#[derive(Debug, Default)]
struct ObjectCounter {
    gets: AtomicUsize,
    bytes: AtomicU64,
}

/// Zero-copy in-memory [`HostIoDriver`] with per-object `gets` & `bytes` telemetry counters.
#[derive(Debug, Default)]
pub struct MemoryObjectDriver {
    objects: RwLock<FxHashMap<ObjectId, (Bytes, Arc<ObjectCounter>)>>,
    total_gets: AtomicUsize,
    total_bytes: AtomicU64,
}

impl MemoryObjectDriver {
    /// Creates an empty `MemoryObjectDriver`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts an in-memory object buffer for `id`.
    pub fn insert(&self, id: ObjectId, data: Bytes) {
        self.objects
            .write()
            .insert(id, (data, Arc::new(ObjectCounter::default())));
    }

    /// Total `PhysicalRead` GETs served across all objects.
    #[must_use]
    pub fn total_gets(&self) -> usize {
        self.total_gets.load(Ordering::Acquire)
    }

    /// Total bytes served across all objects.
    #[must_use]
    pub fn total_bytes(&self) -> u64 {
        self.total_bytes.load(Ordering::Acquire)
    }

    /// `PhysicalRead` GETs served for `id`.
    #[must_use]
    pub fn object_gets(&self, id: ObjectId) -> usize {
        self.objects
            .read()
            .get(&id)
            .map_or(0, |(_, c)| c.gets.load(Ordering::Acquire))
    }

    /// Bytes served for `id`.
    #[must_use]
    pub fn object_bytes(&self, id: ObjectId) -> u64 {
        self.objects
            .read()
            .get(&id)
            .map_or(0, |(_, c)| c.bytes.load(Ordering::Acquire))
    }
}

impl HostIoDriver for MemoryObjectDriver {
    fn drive_sync(&self, scheduler: &IoScheduler, max_batch: usize) -> usize {
        let mut reads = Vec::new();
        scheduler.take_reads(max_batch, &mut reads);
        let count = reads.len();
        if count == 0 {
            return 0;
        }
        let map = self.objects.read();
        for pr in reads {
            match map.get(&pr.object) {
                Some((data, counter)) => {
                    let total = u64::try_from(data.len()).unwrap_or(0);
                    let slice = match pr.read {
                        ByteRead::Range { offset, len, .. } => {
                            let s = usize::try_from(offset).unwrap_or(0).min(data.len());
                            let e = s
                                .saturating_add(usize::try_from(len).unwrap_or(0))
                                .min(data.len());
                            data.slice(s..e)
                        }
                        ByteRead::Suffix { len } => {
                            let l = usize::try_from(len).unwrap_or(0).min(data.len());
                            data.slice(data.len() - l..)
                        }
                    };
                    let nbytes = u64::try_from(slice.len()).unwrap_or(0);
                    counter.gets.fetch_add(1, Ordering::AcqRel);
                    counter.bytes.fetch_add(nbytes, Ordering::AcqRel);
                    self.total_gets.fetch_add(1, Ordering::AcqRel);
                    self.total_bytes.fetch_add(nbytes, Ordering::AcqRel);
                    scheduler.complete(
                        pr.id,
                        Ok(ReadResult {
                            bytes: BufferHandle::new_host(ByteBuffer::from(slice)),
                            object_len: Some(total),
                        }),
                    );
                }
                None => {
                    scheduler.complete(
                        pr.id,
                        Err(Arc::new(vortex_err!(
                            "MemoryObjectDriver missing ObjectId {:?}",
                            pr.object
                        ))),
                    );
                }
            }
        }
        count
    }

    fn drive_async<'a>(
        &'a self,
        scheduler: &'a Arc<IoScheduler>,
        max_batch: usize,
    ) -> BoxFuture<'a, usize> {
        Box::pin(async move { self.drive_sync(scheduler, max_batch) })
    }
}

/// `object_store::ObjectStore`-backed [`HostIoDriver`] for S3, GCS, Azure, HTTP, and local FS.
pub struct ObjectStoreDriver {
    store: Arc<dyn ObjectStore>,
    paths: RwLock<FxHashMap<ObjectId, ObjectPath>>,
    runtime: Option<tokio::runtime::Handle>,
    total_gets: AtomicUsize,
}

impl fmt::Debug for ObjectStoreDriver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectStoreDriver")
            .field("total_gets", &self.total_gets.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl ObjectStoreDriver {
    /// Creates an `ObjectStoreDriver` over `store` (`runtime` is optional and used only by `drive_sync`).
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, runtime: Option<tokio::runtime::Handle>) -> Self {
        Self {
            store,
            paths: RwLock::new(FxHashMap::default()),
            runtime,
            total_gets: AtomicUsize::new(0),
        }
    }

    /// Maps an [`ObjectId`] registered in `IoScheduler` to its [`ObjectPath`] in `ObjectStore`.
    pub fn register_path(&self, id: ObjectId, path: impl Into<ObjectPath>) {
        self.paths.write().insert(id, path.into());
    }

    /// Returns total GETs executed against the underlying `ObjectStore`.
    #[must_use]
    pub fn total_gets(&self) -> usize {
        self.total_gets.load(Ordering::Acquire)
    }

    async fn fetch_one(
        &self,
        pr: PhysicalRead,
    ) -> (crate::io::PhysicalReadId, SharedVortexResult<ReadResult>) {
        let path_opt = self.paths.read().get(&pr.object).cloned();
        let Some(path) = path_opt else {
            return (
                pr.id,
                Err(Arc::new(vortex_err!(
                    "ObjectStoreDriver missing path for {:?}",
                    pr.object
                ))),
            );
        };
        self.total_gets.fetch_add(1, Ordering::AcqRel);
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
        match self.store.get_opts(&path, opts).await {
            Ok(get_res) => {
                let obj_len = get_res.meta.size;
                match get_res.bytes().await {
                    Ok(bytes) => (
                        pr.id,
                        Ok(ReadResult {
                            bytes: BufferHandle::new_host(ByteBuffer::from(bytes)),
                            object_len: Some(obj_len),
                        }),
                    ),
                    Err(e) => (pr.id, Err(Arc::new(vortex_err!("{e}")))),
                }
            }
            Err(e) => (pr.id, Err(Arc::new(vortex_err!("{e}")))),
        }
    }
}

impl HostIoDriver for ObjectStoreDriver {
    fn drive_sync(&self, scheduler: &IoScheduler, max_batch: usize) -> usize {
        let Some(ref handle) = self.runtime else {
            return 0;
        };
        let mut reads = Vec::new();
        scheduler.take_reads(max_batch, &mut reads);
        let count = reads.len();
        if count == 0 {
            return 0;
        }
        let results: Vec<_> = handle.block_on(async {
            let mut futs: FuturesUnordered<_> =
                reads.into_iter().map(|pr| self.fetch_one(pr)).collect();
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

    fn drive_async<'a>(
        &'a self,
        scheduler: &'a Arc<IoScheduler>,
        max_batch: usize,
    ) -> BoxFuture<'a, usize> {
        Box::pin(async move {
            let mut reads = Vec::new();
            scheduler.take_reads(max_batch, &mut reads);
            let count = reads.len();
            if count == 0 {
                return 0;
            }
            let mut futs: FuturesUnordered<_> =
                reads.into_iter().map(|pr| self.fetch_one(pr)).collect();
            while let Some((id, res)) = futs.next().await {
                scheduler.complete(id, res);
            }
            count
        })
    }
}
