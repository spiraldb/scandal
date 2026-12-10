//! Pluggable sans-IO -> host storage driver bridge (`HostIoDriver`, `MemoryObjectDriver`,
//! `ObjectStoreDriver`, `LocalFileDriver`).

#[cfg(unix)]
use core::ffi::{c_int, c_void};
use std::fmt;
use std::fs::File;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::{BoxStream, FuturesUnordered, StreamExt};
use object_store::path::Path as ObjectPath;
use object_store::{GetOptions, GetRange, ObjectStore};
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use tokio::runtime::Handle as TokioHandle;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer, ByteBufferMut};
use vortex_error::{SharedVortexResult, vortex_err};

use crate::io::{ByteRead, IoScheduler, ObjectId, PhysicalRead, PhysicalReadId, ReadResult};

/// Stream of `(PhysicalReadId, SharedVortexResult<ReadResult>)` completions yielded as each
/// individual read in a [`HostIoDriver::execute_batch`] submission finishes.
pub type HostIoBatchStream = BoxStream<'static, (PhysicalReadId, SharedVortexResult<ReadResult>)>;

/// Host I/O execution adapter bridging `scandal`'s sans-IO [`IoScheduler`] to async or blocking storage.
pub trait HostIoDriver: Send + Sync + fmt::Debug + 'static {
    /// Returns `true` when this driver satisfies reads synchronously on the calling thread in minimal
    /// CPU time (e.g. [`MemoryObjectDriver`] or [`LocalFileDriver`] `pread`), allowing [`super::SharedIoPump`]
    /// and `PartitionStream` to pump inline without async task hops.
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

    /// Submits a batch of popped [`PhysicalRead`]s together and yields each `(PhysicalReadId, result)`
    /// as soon as it completes (avoiding per-read async task spawns when the underlying storage
    /// supports multi-range batching such as `VortexReadAt::read_ranges`).
    fn execute_batch(self: Arc<Self>, reads: Vec<PhysicalRead>) -> HostIoBatchStream {
        let futs: FuturesUnordered<_> = reads
            .into_iter()
            .map(move |pr| {
                let driver = Arc::clone(&self);
                let id = pr.id;
                async move { (id, driver.execute_read(pr).await) }
            })
            .collect();
        Box::pin(futs)
    }

    /// Drains up to `max_batch` queued [`PhysicalRead`]s from `scheduler` and completes them synchronously.
    /// Returns the number of physical reads completed.
    fn drive_sync(&self, scheduler: &IoScheduler, max_batch: usize) -> usize;

    /// Releases any driver-internal file descriptor, path entry, or memory buffer associated with `id`.
    fn unregister_object(&self, _id: ObjectId) {}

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

    /// Removes the in-memory object buffer bound to `id`, dropping its backing [`Bytes`] outside the lock.
    pub fn unregister(&self, id: ObjectId) -> bool {
        let removed = self.objects.write().remove(&id);
        let was_present = removed.is_some();
        drop(removed);
        was_present
    }

    /// Number of currently registered in-memory objects.
    #[must_use]
    pub fn registered_count(&self) -> usize {
        self.objects.read().len()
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

    fn unregister_object(&self, id: ObjectId) {
        let _ = self.unregister(id);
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
    pub fn register_file(&self, id: ObjectId, path: impl AsRef<Path>) -> io::Result<u64> {
        let file = File::open(path.as_ref())?;
        let len = file.metadata()?.len();
        self.insert(id, Arc::new(file), len);
        Ok(len)
    }

    /// Registers an already-opened `Arc<File>` with known `file_len` under `id`.
    pub fn insert(&self, id: ObjectId, file: Arc<File>, file_len: u64) {
        self.files.write().insert(id, (file, file_len));
    }

    /// Unregisters `id`, dropping its `Arc<File>` handle outside the lock so the OS file descriptor
    /// closes immediately once no `pread` is in flight.
    pub fn unregister(&self, id: ObjectId) -> bool {
        let removed = self.files.write().remove(&id);
        let was_present = removed.is_some();
        drop(removed);
        was_present
    }

    /// Number of currently registered open local files.
    #[must_use]
    pub fn registered_count(&self) -> usize {
        self.files.read().len()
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
        let (file_ptr, raw_fd, file_len) = {
            let guard = self.files.read();
            let Some((file, file_len)) = guard.get(&pr.object) else {
                return Err(Arc::new(vortex_err!(
                    "LocalFileDriver missing ObjectId {:?}",
                    pr.object
                )));
            };
            #[cfg(unix)]
            {
                use std::os::fd::AsRawFd;
                // Keep `Arc<File>` alive across the `pread` syscall without holding the RwLock!
                (Arc::clone(file), file.as_raw_fd(), *file_len)
            }
            #[cfg(not(unix))]
            {
                (Arc::clone(file), 0_i32, *file_len)
            }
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
        let buf = read_exact_positional_aligned(&file_ptr, raw_fd, length, align, offset)?;
        self.total_gets.fetch_add(1, Ordering::AcqRel);
        self.total_bytes
            .fetch_add(u64::try_from(length).unwrap_or(0), Ordering::AcqRel);
        Ok(ReadResult::new(BufferHandle::new_host(buf), obj_len))
    }
}

/// Zero-memset aligned positional `pread` on Unix: allocates `ByteBufferMut::with_capacity_aligned`
/// without zero-filling and drives POSIX `pread` directly into `spare_capacity_mut()` in an
/// `EINTR` / partial-read loop, calling `set_len(length)` strictly after all `0..length` bytes
/// have been initialized by the kernel.
#[cfg(unix)]
fn read_exact_positional_aligned(
    _keep_alive: &Arc<File>,
    raw_fd: c_int,
    length: usize,
    align: Alignment,
    offset: u64,
) -> SharedVortexResult<ByteBuffer> {
    unsafe extern "C" {
        fn pread(fd: c_int, buf: *mut c_void, count: usize, offset: i64) -> isize;
    }

    if length == 0 {
        return Ok(ByteBufferMut::empty_aligned(align).freeze());
    }
    let mut buf = ByteBufferMut::with_capacity_aligned(length, align);
    let spare = buf.spare_capacity_mut();
    if spare.len() < length {
        return Err(Arc::new(vortex_err!(
            "ByteBufferMut::with_capacity_aligned allocated {} < {length} bytes",
            spare.len()
        )));
    }
    let base_ptr = spare.as_mut_ptr().cast::<u8>();
    let mut done = 0usize;

    while done < length {
        let cur_off = offset
            .checked_add(u64::try_from(done).unwrap_or(0))
            .and_then(|o| i64::try_from(o).ok())
            .ok_or_else(|| {
                Arc::new(vortex_err!(
                    "LocalFileDriver pread offset overflow at {offset} + {done}"
                ))
            })?;
        // SAFETY: `done < length <= spare.len()`, `raw_fd` is kept open by `_keep_alive: &Arc<File>`,
        // and `base_ptr.add(done)` points to `length - done` valid writable uninitialized bytes
        // exclusively owned by `buf`.
        let rc = unsafe {
            pread(
                raw_fd,
                base_ptr.add(done).cast::<c_void>(),
                length - done,
                cur_off,
            )
        };
        if rc > 0 {
            #[expect(clippy::cast_sign_loss, reason = "checked rc > 0")]
            let n = rc as usize;
            if n > length - done {
                return Err(Arc::new(vortex_err!(
                    "LocalFileDriver pread returned {n} > requested {}",
                    length - done
                )));
            }
            done += n;
        } else if rc == 0 {
            return Err(Arc::new(vortex_err!(
                "LocalFileDriver unexpected EOF at offset {} (read {done}/{length} bytes)",
                offset.saturating_add(u64::try_from(done).unwrap_or(0))
            )));
        } else {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(Arc::new(vortex_err!(
                "LocalFileDriver pread failed at offset {}: {err}",
                offset.saturating_add(u64::try_from(done).unwrap_or(0))
            )));
        }
    }

    // SAFETY: The loop exited cleanly with `done == length`, guaranteeing the kernel initialized
    // every byte in `0..length` inside `buf`'s aligned allocation.
    unsafe { buf.set_len(length) };
    Ok(buf.freeze())
}

#[cfg(not(unix))]
fn read_exact_positional_aligned(
    file: &Arc<File>,
    _raw_fd: i32,
    length: usize,
    align: Alignment,
    mut offset: u64,
) -> SharedVortexResult<ByteBuffer> {
    let mut buf = ByteBufferMut::zeroed_aligned(length, align);
    let mut dst = buf.as_mut_slice();
    #[cfg(windows)]
    {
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
    }
    #[cfg(not(windows))]
    {
        use std::io::{Read, Seek, SeekFrom};
        let mut f = file
            .try_clone()
            .map_err(|e| Arc::new(vortex_err!("LocalFileDriver try_clone failed: {e}")))?;
        f.seek(SeekFrom::Start(offset))
            .map_err(|e| Arc::new(vortex_err!("LocalFileDriver seek failed: {e}")))?;
        f.read_exact(dst)
            .map_err(|e| Arc::new(vortex_err!("LocalFileDriver read_exact failed: {e}")))?;
    }
    Ok(buf.freeze())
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
        if count >= 4 {
            let total_bytes: u64 = reads
                .iter()
                .map(|pr| match pr.read {
                    ByteRead::Range { len, .. } | ByteRead::Suffix { len } => u64::from(len),
                })
                .sum();
            if total_bytes >= 512 * 1024 {
                let n_workers = count.min(16);
                let next_idx = AtomicUsize::new(0);
                type CompletedRead = (crate::io::PhysicalReadId, SharedVortexResult<ReadResult>);
                let results: parking_lot::Mutex<Vec<Option<CompletedRead>>> =
                    parking_lot::Mutex::new((0..count).map(|_| None).collect());
                std::thread::scope(|scope| {
                    for _ in 0..n_workers {
                        let next_ref = &next_idx;
                        let reads_ref = &reads;
                        let res_ref = &results;
                        scope.spawn(move || loop {
                            let idx = next_ref.fetch_add(1, Ordering::Relaxed);
                            if idx >= reads_ref.len() {
                                break;
                            }
                            let pr = &reads_ref[idx];
                            let res = self.pread_one(pr);
                            res_ref.lock()[idx] = Some((pr.id, res));
                        });
                    }
                });
                for (id, res) in results.into_inner().into_iter().flatten() {
                    scheduler.complete(id, res);
                }
                return count;
            }
        }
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

    fn unregister_object(&self, id: ObjectId) {
        let _ = self.unregister(id);
    }
}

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

    fn unregister_object(&self, id: ObjectId) {
        let _ = self.unregister(id);
    }
}

#[cfg(test)]
mod tests {
    use std::env;
    use std::fs::{self, File, OpenOptions};
    use std::io::Write;
    use std::path::PathBuf;
    use std::process;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use vortex_buffer::Alignment;

    use crate::io::{
        ByteRead, MemoryPlacement, ObjectId, ObjectIdentity, PhysicalRead, PhysicalReadId, Priority,
    };

    use super::{HostIoDriver, LocalFileDriver};

    fn unique_temp_path(tag: &str) -> PathBuf {
        static NEXT_ID: AtomicU64 = AtomicU64::new(1);
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        env::temp_dir().join(format!(
            "scandal_local_file_driver_{tag}_{}_{id}.bin",
            process::id()
        ))
    }

    #[test]
    fn local_file_driver_exact_aligned_suffix_empty_and_eof() {
        let path = unique_temp_path("exact_eof");
        let payload: Vec<u8> = (0..16_384_usize)
            .map(|i| u8::try_from((i.wrapping_mul(37).wrapping_add(11)) & 0xFF).unwrap_or(0))
            .collect();
        {
            let mut f = match OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&path)
            {
                Ok(f) => f,
                Err(e) => unreachable!("temp file create failed: {e}"),
            };
            assert!(f.write_all(&payload).is_ok());
            assert!(f.sync_data().is_ok());
        }

        let driver = LocalFileDriver::new();
        let obj = ObjectId(7);
        let registered_len = match driver.register_file(obj, &path) {
            Ok(n) => n,
            Err(e) => unreachable!("register_file failed: {e}"),
        };
        assert_eq!(registered_len, 16_384);

        let make_pr = |id: u64, read: ByteRead| PhysicalRead {
            id: PhysicalReadId(id),
            object: obj,
            identity: ObjectIdentity::unique("local_test"),
            read,
            priority: Priority::Demand,
            placement: MemoryPlacement::Host,
        };

        // 1. Aligned interior range (`Alignment::new(64)`)
        let align64 = Alignment::new(64);
        let res1 = match driver
            .execute_read_sync(make_pr(1, ByteRead::range_aligned(137, 4_096, align64)))
        {
            Some(Ok(r)) => r,
            other => unreachable!("expected aligned range read success, got {other:?}"),
        };
        let host1 = res1.bytes.as_host();
        assert_eq!(host1.as_slice(), &payload[137..137 + 4_096]);
        assert!(host1.is_aligned(align64));
        assert_eq!(res1.object_len, None);

        // 2. Zero-length read (`len == 0`) with 64-byte alignment
        let res_zero =
            match driver.execute_read_sync(make_pr(2, ByteRead::range_aligned(500, 0, align64))) {
                Some(Ok(r)) => r,
                other => unreachable!("expected zero-length read success, got {other:?}"),
            };
        assert!(res_zero.bytes.is_empty());
        assert!(res_zero.bytes.as_host().is_aligned(align64));

        // 3. Suffix read (`ByteRead::suffix(512)`)
        let res_suf = match driver.execute_read_sync(make_pr(3, ByteRead::suffix(512))) {
            Some(Ok(r)) => r,
            other => unreachable!("expected suffix read success, got {other:?}"),
        };
        assert_eq!(
            res_suf.bytes.as_host().as_slice(),
            &payload[payload.len() - 512..]
        );
        assert_eq!(res_suf.object_len, Some(16_384));

        // 4. Read extending past EOF must fail cleanly without uninitialized exposure!
        let eof_res = driver.execute_read_sync(make_pr(4, ByteRead::range(16_000, 1_024)));
        assert!(
            matches!(eof_res, Some(Err(_))),
            "expected UnexpectedEof error when reading past EOF, got {eof_res:?}"
        );

        // 5. Partial-read loop verification via Unix FIFO / pipe (`pread` not seekable on pipes,
        //    so verify overflow offset rejection cleanly as well).
        let overflow_res = driver.execute_read_sync(make_pr(5, ByteRead::range(u64::MAX - 4, 16)));
        assert!(
            matches!(overflow_res, Some(Err(_))),
            "expected offset overflow error, got {overflow_res:?}"
        );

        assert_eq!(driver.total_gets(), 3);
        assert_eq!(driver.total_bytes(), 4_096 + 512);

        let _ = fs::remove_file(&path);
        let _ = Arc::new(File::open("/dev/null"));
    }
}
