//! Pluggable sans-IO -> host storage driver bridge (`HostIoDriver`, `MemoryObjectDriver`,
//! `ObjectStoreDriver`, `LocalFileDriver`).

use std::fmt;
use std::fs::File;
use std::path::Path;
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
use vortex_buffer::{ByteBuffer, ByteBufferMut};
use vortex_error::{SharedVortexResult, vortex_err};

use crate::io::{ByteRead, IoScheduler, ObjectId, PhysicalRead, ReadResult};

/// Host I/O execution adapter bridging `scandal`'s sans-IO [`IoScheduler`] to async or blocking storage.
pub trait HostIoDriver: Send + Sync + fmt::Debug + 'static {
    /// Returns `true` when this driver satisfies reads synchronously on the calling thread in minimal
    /// CPU time (e.g. [`MemoryObjectDriver`] or [`LocalFileDriver`] `pread`), allowing [`super::SharedIoPump`]
    /// and [`super::PartitionStream`] to pump inline without async task hops.
    fn is_synchronous(&self) -> bool {
        false
    }

    /// Executes a single popped [`PhysicalRead`] synchronously without boxing a future when supported
    /// (`Some(res)` when [`Self::is_synchronous`] is `true`, `None` for async drivers).
    fn execute_read_sync(&self, _pr: PhysicalRead) -> Option<SharedVortexResult<ReadResult>> {
        None
    }

    /// Executes a single popped [`PhysicalRead`] and returns its [`ReadResult`] without completing it
    /// on `scheduler` yet (used by [`super::SharedIoPump`] for continuous `FuturesUnordered` pipelining
    /// and exact `physical_gets` / `bytes_read` / `max_in_flight_reads` accounting).
    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<ReadResult>>;

    /// Drains up to `max_batch` queued [`PhysicalRead`]s from `scheduler` and completes them synchronously.
    /// Returns the number of physical reads completed.
    fn drive_sync(&self, scheduler: &IoScheduler, max_batch: usize) -> usize;

    /// Drains up to `max_batch` queued [`PhysicalRead`]s from `scheduler` and completes them asynchronously.
    /// Returns the number of physical reads completed.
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
            let mut futs: FuturesUnordered<_> = reads
                .into_iter()
                .map(|pr| {
                    let id = pr.id;
                    async move { (id, self.execute_read(pr).await) }
                })
                .collect();
            while let Some((id, res)) = futs.next().await {
                scheduler.complete(id, res);
            }
            count
        })
    }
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

    fn exec_sync_one(&self, pr: &PhysicalRead) -> SharedVortexResult<ReadResult> {
        let map = self.objects.read();
        let Some((data, counter)) = map.get(&pr.object) else {
            return Err(Arc::new(vortex_err!(
                "MemoryObjectDriver missing ObjectId {:?}",
                pr.object
            )));
        };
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
        let aligned = ByteBuffer::from(slice).aligned(pr.read.alignment());
        Ok(ReadResult {
            bytes: BufferHandle::new_host(aligned),
            object_len: Some(total),
        })
    }
}

impl HostIoDriver for MemoryObjectDriver {
    fn is_synchronous(&self) -> bool {
        true
    }

    fn execute_read_sync(&self, pr: PhysicalRead) -> Option<SharedVortexResult<ReadResult>> {
        Some(self.exec_sync_one(&pr))
    }

    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<ReadResult>> {
        let res = self.exec_sync_one(&pr);
        Box::pin(async move { res })
    }

    fn drive_sync(&self, scheduler: &IoScheduler, max_batch: usize) -> usize {
        let mut reads = Vec::new();
        scheduler.take_reads(max_batch, &mut reads);
        let count = reads.len();
        for pr in reads {
            let id = pr.id;
            let res = self.exec_sync_one(&pr);
            scheduler.complete(id, res);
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

/// Direct positional-`pread` (`FileExt::read_exact_at` / `seek_read`) local NVMe [`HostIoDriver`]
/// bypassing `ObjectStore` async path parsing and `spawn_blocking` thread-pool hops.
#[derive(Debug, Default)]
pub struct LocalFileDriver {
    files: RwLock<FxHashMap<ObjectId, (Arc<File>, u64)>>,
    total_gets: AtomicUsize,
    total_bytes: AtomicU64,
}

impl LocalFileDriver {
    /// Creates an empty `LocalFileDriver`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Opens `path` and registers its `File` handle + byte length under `id`.
    pub fn register_file(&self, id: ObjectId, path: impl AsRef<Path>) -> std::io::Result<u64> {
        let file = File::open(path.as_ref())?;
        let len = file.metadata()?.len();
        self.insert(id, Arc::new(file), len);
        Ok(len)
    }

    /// Registers an already-opened `Arc<File>` with known `file_len` under `id`.
    pub fn insert(&self, id: ObjectId, file: Arc<File>, file_len: u64) {
        self.files.write().insert(id, (file, file_len));
    }

    /// Total `pread` calls served across all registered files.
    #[must_use]
    pub fn total_gets(&self) -> usize {
        self.total_gets.load(Ordering::Acquire)
    }

    /// Total bytes read across all registered files.
    #[must_use]
    pub fn total_bytes(&self) -> u64 {
        self.total_bytes.load(Ordering::Acquire)
    }

    fn pread_one(&self, pr: &PhysicalRead) -> SharedVortexResult<ReadResult> {
        let entry = self.files.read().get(&pr.object).cloned();
        let Some((file, file_len)) = entry else {
            return Err(Arc::new(vortex_err!(
                "LocalFileDriver missing ObjectId {:?}",
                pr.object
            )));
        };
        let (offset, length, align, obj_len) = match pr.read {
            ByteRead::Range {
                offset,
                len,
                alignment,
            } => (offset, usize::try_from(len).unwrap_or(0), alignment, None),
            ByteRead::Suffix { len } => {
                let actual = u64::from(len).min(file_len);
                (
                    file_len.saturating_sub(actual),
                    usize::try_from(actual).unwrap_or(0),
                    pr.read.alignment(),
                    Some(file_len),
                )
            }
        };
        let mut buf = ByteBufferMut::zeroed_aligned(length, align);
        read_exact_positional(&file, buf.as_mut_slice(), offset)?;
        self.total_gets.fetch_add(1, Ordering::AcqRel);
        self.total_bytes
            .fetch_add(u64::try_from(length).unwrap_or(0), Ordering::AcqRel);
        Ok(ReadResult::new(
            BufferHandle::new_host(buf.freeze()),
            obj_len,
        ))
    }
}

#[cfg(unix)]
fn read_exact_positional(file: &File, dst: &mut [u8], offset: u64) -> SharedVortexResult<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(dst, offset)
        .map_err(|e| Arc::new(vortex_err!("LocalFileDriver pread failed at {offset}: {e}")))
}

#[cfg(windows)]
fn read_exact_positional(
    file: &File,
    mut dst: &mut [u8],
    mut offset: u64,
) -> SharedVortexResult<()> {
    use std::os::windows::fs::FileExt;
    while !dst.is_empty() {
        let n = file
            .seek_read(dst, offset)
            .map_err(|e| Arc::new(vortex_err!("LocalFileDriver seek_read failed: {e}")))?;
        if n == 0 {
            return Err(Arc::new(vortex_err!(
                "LocalFileDriver unexpected EOF at {offset}"
            )));
        }
        dst = &mut dst[n..];
        offset = offset.saturating_add(n as u64);
    }
    Ok(())
}

impl HostIoDriver for LocalFileDriver {
    fn is_synchronous(&self) -> bool {
        true
    }

    fn execute_read_sync(&self, pr: PhysicalRead) -> Option<SharedVortexResult<ReadResult>> {
        Some(self.pread_one(&pr))
    }

    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<ReadResult>> {
        let res = self.pread_one(&pr);
        Box::pin(async move { res })
    }

    fn drive_sync(&self, scheduler: &IoScheduler, max_batch: usize) -> usize {
        let mut reads = Vec::new();
        scheduler.take_reads(max_batch, &mut reads);
        let count = reads.len();
        for pr in reads {
            let id = pr.id;
            let res = self.pread_one(&pr);
            scheduler.complete(id, res);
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
    pub fn new(store: Arc<dyn ObjectStore>, runtime: Option<tokio::runtime::Handle>) -> Self {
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

    async fn fetch_result(&self, pr: PhysicalRead) -> SharedVortexResult<ReadResult> {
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
        match self.store.get_opts(&path, opts).await {
            Ok(get_res) => {
                let obj_len = get_res.meta.size;
                match get_res.bytes().await {
                    Ok(bytes) => {
                        let nbytes = u64::try_from(bytes.len()).unwrap_or(0);
                        self.total_bytes.fetch_add(nbytes, Ordering::AcqRel);
                        Ok(ReadResult {
                            bytes: BufferHandle::new_host(ByteBuffer::from(bytes).aligned(align)),
                            object_len: Some(obj_len),
                        })
                    }
                    Err(e) => Err(Arc::new(vortex_err!("{e}"))),
                }
            }
            Err(e) => Err(Arc::new(vortex_err!("{e}"))),
        }
    }
}

impl HostIoDriver for ObjectStoreDriver {
    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<ReadResult>> {
        Box::pin(self.fetch_result(pr))
    }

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
            let mut futs: FuturesUnordered<_> = reads
                .into_iter()
                .map(|pr| {
                    let id = pr.id;
                    async move { (id, self.fetch_result(pr).await) }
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
}
