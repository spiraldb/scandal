//! Pluggable sans-IO -> host storage driver bridge (`HostIoDriver`, `MemoryObjectDriver`,
//! `LocalFileDriver`).

#[cfg(unix)]
use core::ffi::{c_int, c_void};
use std::fmt;
use std::fs::File;
use std::io;
#[cfg(unix)]
use std::os::fd::AsRawFd;
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use bytes::Bytes;
use futures::future::{BoxFuture, select};
use futures::stream::{FuturesUnordered, StreamExt};
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer, ByteBufferMut};
use vortex_error::{SharedVortexResult, VortexResult, vortex_err};

use crate::Waiter;
use crate::io::{ByteRead, IoScheduler, ObjectId, PhysicalRead, PhysicalReadResult};

/// Execution capability mode of a [`HostIoDriver`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash)]
pub enum IoDriverMode {
    /// Satisfies all reads synchronously on the calling thread in minimal CPU time
    /// (e.g., [`MemoryObjectDriver`] or [`LocalFileDriver`]).
    Sync,
    /// Can complete every scheduled read via [`HostIoDriver::drive_sync`] on the calling
    /// thread without an independent pump, though too slow for inline executor polling.
    Blocking,
    /// Asynchronous transport requiring an independent I/O pump.
    #[default]
    Async,
    /// Mixed transport where some reads may complete inline via
    /// [`HostIoDriver::execute_read_sync`] while others require async submission.
    Mixed,
}

impl IoDriverMode {
    /// Returns `true` when all reads complete synchronously in minimal CPU time.
    #[inline]
    #[must_use]
    pub const fn is_synchronous(self) -> bool {
        matches!(self, Self::Sync)
    }

    /// Returns `true` when every scheduled read can complete via [`HostIoDriver::drive_sync`].
    #[inline]
    #[must_use]
    pub const fn supports_blocking(self) -> bool {
        matches!(self, Self::Sync | Self::Blocking)
    }

    /// Returns `true` when individual reads may complete inline via [`HostIoDriver::execute_read_sync`].
    #[inline]
    #[must_use]
    pub const fn supports_inline_reads(self) -> bool {
        matches!(self, Self::Sync | Self::Mixed)
    }
}

impl IoScheduler {
    /// Drive up to `max_batch` reads for a blocked operation. If another driver
    /// owns its reads or a grant is pending, wait for completion or new demand.
    /// A zero batch size cannot make progress and returns an error.
    pub async fn drive_or_wait(
        self: &Arc<Self>,
        driver: &dyn HostIoDriver,
        max_batch: usize,
        blocked: Waiter,
    ) -> VortexResult<()> {
        if max_batch == 0 {
            return Err(vortex_err!("drive_or_wait requires a nonzero batch size"));
        }
        // Snapshot before dispatch so a grant refund during the drain wakes us.
        let demand = self.driver_waiter();
        if driver.drive_async(self, max_batch).await? == 0 {
            let _ = select(blocked.wait(), demand.wait()).await;
        }
        Ok(())
    }

    /// Drive one batch of reads, acknowledging every issued ID even if the
    /// batch is dropped mid-flight. Dropping a read future must cancel its I/O.
    pub async fn drive_reads<F>(
        &self,
        max_batch: usize,
        execute: impl Fn(PhysicalRead) -> F,
    ) -> usize
    where
        F: Future<Output = SharedVortexResult<PhysicalReadResult>>,
    {
        let reads = self.issue_reads(None, max_batch);
        let count = reads.len();
        if count == 0 {
            return 0;
        }
        let execute = &execute;
        let mut pending: FuturesUnordered<_> = reads
            .into_iter()
            .map(|(read, submission)| async move {
                let result = execute(read).await;
                submission.complete(result);
            })
            .collect();
        while pending.next().await.is_some() {}
        count
    }
}

/// Host I/O execution adapter bridging `scandal`'s sans-IO [`IoScheduler`] to async or blocking storage.
pub trait HostIoDriver: Send + Sync + fmt::Debug + std::any::Any {
    /// Object IDs are local to a scheduler. Standalone transports have no
    /// owner. Wrappers around bound transports must forward this binding,
    /// even after the owner expires.
    fn scheduler_owner(&self) -> Option<&Weak<IoScheduler>> {
        None
    }

    /// Check before issuing work. An expired binding never becomes standalone.
    fn validate_scheduler(&self, scheduler: &IoScheduler) -> VortexResult<()> {
        if let Some(owner) = self.scheduler_owner() {
            let owner = owner
                .upgrade()
                .ok_or_else(|| vortex_err!("I/O driver scheduler expired"))?;
            if !std::ptr::eq(owner.as_ref(), scheduler) {
                return Err(vortex_err!("I/O driver belongs to a different scheduler"));
            }
        }
        Ok(())
    }

    /// Execution capability mode of this driver (default: [`IoDriverMode::Async`]).
    fn mode(&self) -> IoDriverMode {
        IoDriverMode::Async
    }

    /// The caller must validate the scheduler before popping reads.
    /// Executes a single popped [`PhysicalRead`] synchronously without boxing a future when supported
    /// (`None` leaves the request for asynchronous submission).
    fn execute_read_sync(
        &self,
        _pr: &PhysicalRead,
    ) -> Option<SharedVortexResult<PhysicalReadResult>> {
        None
    }

    /// Executes a single popped [`PhysicalRead`] and returns its [`PhysicalReadResult`] without completing it
    /// on `scheduler` yet (used by `scandal_tokio::SharedIoPump` for continuous `FuturesUnordered` pipelining
    /// and exact `physical_gets` / `bytes_read` / `max_in_flight_reads` accounting).
    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>>;

    /// Executes a read with an optional scheduler for reporting physical transfer samples.
    /// Wrappers should forward the scheduler on cache misses. Completion stays with the caller.
    fn execute_read_with_scheduler<'a>(
        &'a self,
        pr: PhysicalRead,
        scheduler: Option<&'a IoScheduler>,
    ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
        if let Some(scheduler) = scheduler
            && let Err(error) = self.validate_scheduler(scheduler)
        {
            return Box::pin(async move { Err(Arc::new(error)) });
        }
        self.execute_read(pr)
    }

    /// Drains up to `max_batch` queued [`PhysicalRead`]s from `scheduler` and completes them synchronously.
    /// Returns the number of physical reads completed. An incompatible
    /// scheduler fails before issuance. Overrides must preserve this check.
    fn drive_sync(&self, scheduler: &IoScheduler, max_batch: usize) -> VortexResult<usize> {
        self.validate_scheduler(scheduler)?;
        let reads = scheduler.issue_reads(None, max_batch);
        let count = reads.len();
        for (read, ack) in reads {
            let result = self.execute_read_sync(&read).unwrap_or_else(|| {
                Err(Arc::new(vortex_err!(
                    "asynchronous transport needs an I/O pump"
                )))
            });
            ack.complete(result);
        }
        Ok(count)
    }

    /// Releases any driver-internal file descriptor, path entry, or memory buffer associated with `id`.
    fn unregister_object(&self, _id: ObjectId) {}

    /// Drains up to `max_batch` queued [`PhysicalRead`]s from `scheduler` and completes them asynchronously.
    /// Returns the number of physical reads completed. An incompatible
    /// scheduler fails before issuance. Overrides must preserve this check.
    fn drive_async<'a>(
        &'a self,
        scheduler: &'a Arc<IoScheduler>,
        max_batch: usize,
    ) -> BoxFuture<'a, VortexResult<usize>> {
        Box::pin(async move {
            self.validate_scheduler(scheduler)?;
            Ok(scheduler
                .drive_reads(max_batch, |read| {
                    self.execute_read_with_scheduler(read, Some(scheduler))
                })
                .await)
        })
    }
}

impl dyn HostIoDriver {
    /// Returns `true` when all reads complete synchronously in minimal CPU time.
    #[inline]
    #[must_use]
    pub fn is_synchronous(&self) -> bool {
        self.mode().is_synchronous()
    }

    /// Returns `true` when every scheduled read can complete via [`HostIoDriver::drive_sync`].
    #[inline]
    #[must_use]
    pub fn supports_blocking(&self) -> bool {
        self.mode().supports_blocking()
    }

    /// Returns `true` when individual reads may complete inline via [`HostIoDriver::execute_read_sync`].
    #[inline]
    #[must_use]
    pub fn supports_inline_reads(&self) -> bool {
        self.mode().supports_inline_reads()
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
    owner: Option<Weak<IoScheduler>>,
    objects: RwLock<FxHashMap<ObjectId, (Bytes, Arc<ObjectCounter>)>>,
    total_gets: AtomicUsize,
    total_bytes: AtomicU64,
}

impl MemoryObjectDriver {
    /// Create an empty driver restricted to this scheduler's object IDs.
    #[must_use]
    pub fn for_scheduler(scheduler: &Arc<IoScheduler>) -> Self {
        Self {
            owner: Some(Arc::downgrade(scheduler)),
            ..Self::default()
        }
    }

    /// Creates an empty `MemoryObjectDriver`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts an in-memory object buffer for `id`.
    pub fn insert(&self, id: ObjectId, data: Bytes) {
        // A foreign owner may reenter the registry when its last alias goes.
        let old = self
            .objects
            .write()
            .insert(id, (data, Arc::new(ObjectCounter::default())));
        drop(old);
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

    fn exec_sync_one(&self, pr: &PhysicalRead) -> SharedVortexResult<PhysicalReadResult> {
        let map = self.objects.read();
        let Some((data, counter)) = map.get(&pr.object) else {
            return Err(Arc::new(vortex_err!(
                "MemoryObjectDriver missing ObjectId {:?}",
                pr.object
            )));
        };
        let total = u64::try_from(data.len()).unwrap_or(0);
        let slice = match pr.read {
            ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                ..
            } => {
                let s = usize::try_from(offset).unwrap_or(0).min(data.len());
                let e = s
                    .saturating_add(usize::try_from(len).unwrap_or(0))
                    .min(data.len());
                data.slice(s..e)
            }
            ByteRead::Suffix { len_bytes: len } => {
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
        Ok(PhysicalReadResult {
            bytes: BufferHandle::new_host(aligned),
            object_len_bytes: Some(total),
        })
    }
}

impl HostIoDriver for MemoryObjectDriver {
    fn scheduler_owner(&self) -> Option<&Weak<IoScheduler>> {
        self.owner.as_ref()
    }

    fn mode(&self) -> IoDriverMode {
        IoDriverMode::Sync
    }

    fn execute_read_sync(
        &self,
        pr: &PhysicalRead,
    ) -> Option<SharedVortexResult<PhysicalReadResult>> {
        Some(self.exec_sync_one(pr))
    }

    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
        let res = self.exec_sync_one(&pr);
        Box::pin(async move { res })
    }

    fn drive_async<'a>(
        &'a self,
        scheduler: &'a Arc<IoScheduler>,
        max_batch: usize,
    ) -> BoxFuture<'a, VortexResult<usize>> {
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
    owner: Option<Weak<IoScheduler>>,
    files: RwLock<FxHashMap<ObjectId, (Arc<File>, u64)>>,
    total_gets: AtomicUsize,
    total_bytes: AtomicU64,
}

impl LocalFileDriver {
    /// Create an empty driver restricted to this scheduler's object IDs.
    #[must_use]
    pub fn for_scheduler(scheduler: &Arc<IoScheduler>) -> Self {
        Self {
            owner: Some(Arc::downgrade(scheduler)),
            ..Self::default()
        }
    }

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
        let old = self.files.write().insert(id, (file, file_len));
        drop(old);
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

    fn pread_one(&self, pr: &PhysicalRead) -> SharedVortexResult<PhysicalReadResult> {
        let (file_ptr, file_len) = {
            let guard = self.files.read();
            let Some((file, file_len)) = guard.get(&pr.object) else {
                return Err(Arc::new(vortex_err!(
                    "LocalFileDriver missing ObjectId {:?}",
                    pr.object
                )));
            };
            (Arc::clone(file), *file_len)
        };
        let (offset, length, align, obj_len) = match pr.read {
            ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                alignment,
            } => (offset, usize::try_from(len).unwrap_or(0), alignment, None),
            ByteRead::Suffix { len_bytes: len } => {
                let actual = u64::from(len).min(file_len);
                (
                    file_len.saturating_sub(actual),
                    usize::try_from(actual).unwrap_or(0),
                    pr.read.alignment(),
                    Some(file_len),
                )
            }
        };
        let buf = Self::read_at(&file_ptr, offset, length, align)?;
        self.total_gets.fetch_add(1, Ordering::AcqRel);
        self.total_bytes
            .fetch_add(u64::try_from(length).unwrap_or(0), Ordering::AcqRel);
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(buf),
            obj_len,
        ))
    }

    /// Read into one aligned allocation without moving the file cursor.
    /// The borrow covers the entire synchronous transfer, even if its
    /// caller is an asynchronous adapter with a cancellable future.
    pub fn read_at(
        file: &File,
        offset: u64,
        length: usize,
        align: Alignment,
    ) -> SharedVortexResult<ByteBuffer> {
        read_exact_positional_aligned(file, length, align, offset)
    }
}

/// Zero-memset aligned positional `pread` on Unix: allocates `ByteBufferMut::with_capacity_aligned`
/// without zero-filling and drives POSIX `pread` directly into `spare_capacity_mut()` in an
/// `EINTR` / partial-read loop, calling `set_len(length)` strictly after all `0..length` bytes
/// have been initialized by the kernel.
#[cfg(unix)]
fn read_exact_positional_aligned(
    file: &File,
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
        // SAFETY: `done < length <= spare.len()`, the file is borrowed through the syscall,
        // and `base_ptr.add(done)` points to `length - done` valid writable uninitialized bytes
        // exclusively owned by `buf`.
        let rc = unsafe {
            pread(
                file.as_raw_fd(),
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
    file: &File,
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
    fn scheduler_owner(&self) -> Option<&Weak<IoScheduler>> {
        self.owner.as_ref()
    }

    fn mode(&self) -> IoDriverMode {
        IoDriverMode::Sync
    }

    fn execute_read_sync(
        &self,
        pr: &PhysicalRead,
    ) -> Option<SharedVortexResult<PhysicalReadResult>> {
        Some(self.pread_one(pr))
    }

    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
        let res = self.pread_one(&pr);
        Box::pin(async move { res })
    }

    fn drive_async<'a>(
        &'a self,
        scheduler: &'a Arc<IoScheduler>,
        max_batch: usize,
    ) -> BoxFuture<'a, VortexResult<usize>> {
        Box::pin(async move { self.drive_sync(scheduler, max_batch) })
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
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Weak};

    use futures::FutureExt;
    use futures::future::{BoxFuture, pending};
    use std::task::{Context, Waker};
    use vortex_array::buffer::BufferHandle;
    use vortex_buffer::{Alignment, ByteBuffer};
    use vortex_error::{SharedVortexResult, VortexResult, vortex_bail};

    use crate::io::{
        ByteRead, DispatchPriority, FetchPriority, IoIntent, IoLimits, IoScheduler,
        MemoryPlacement, ObjectId, ObjectIdentity, ObjectSpec, PhysicalRead, PhysicalReadId,
        PhysicalReadResult, ReadBatchBuilder, ReadBatchStep, ReadTarget,
    };

    use super::{Bytes, HostIoDriver, LocalFileDriver, MemoryObjectDriver};

    #[test]
    fn zero_dispatch_observes_another_drivers_completion() -> VortexResult<()> {
        for complete_before_drain in [false, true] {
            let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
            let object = scheduler.register(ObjectSpec::nvme("shared", Some(64)));
            let scope = scheduler.scope();
            let mut session = scope.session();
            let mut builder = ReadBatchBuilder::with_capacity(1);
            builder.add_fetch(ReadTarget::new(object, ByteRead::range(0, 64)));
            let batch = scope.submit_batch(&mut session, builder, FetchPriority::Normal);
            let ReadBatchStep::Blocked(waiter) = batch.poll() else {
                vortex_bail!("expected an outstanding read");
            };

            let mut reads = Vec::new();
            assert_eq!(scheduler.take_reads(1, &mut reads), 1);
            let driver = MemoryObjectDriver::new();
            let mut progress = std::pin::pin!(scheduler.drive_or_wait(&driver, 128, waiter));
            if !complete_before_drain {
                assert!(progress.as_mut().now_or_never().is_none());
            }
            let payload = BufferHandle::new_host(ByteBuffer::full(42, 64));
            scheduler.complete(reads[0].id, Ok(PhysicalReadResult::new(payload, None)));
            assert!(matches!(progress.now_or_never(), Some(Ok(()))));
            assert!(matches!(batch.poll(), ReadBatchStep::Ready(Ok(_))));
        }
        Ok(())
    }

    #[test]
    fn retired_memory_owners_can_observe_the_new_mapping() {
        struct Owner(Weak<MemoryObjectDriver>, ObjectId);
        impl AsRef<[u8]> for Owner {
            fn as_ref(&self) -> &[u8] {
                b"old"
            }
        }
        impl Drop for Owner {
            fn drop(&mut self) {
                let driver = self.0.upgrade().unwrap();
                let objects = driver
                    .objects
                    .try_read()
                    .expect("retired inside registry write");
                assert_eq!(objects[&self.1].0.as_ref(), b"new");
            }
        }
        let driver = Arc::new(MemoryObjectDriver::new());
        let id = IoScheduler::default().register(ObjectSpec::nvme("replacement", Some(3)));
        driver.insert(id, Bytes::from_owner(Owner(Arc::downgrade(&driver), id)));
        driver.insert(id, Bytes::from_static(b"new"));
        assert!(driver.unregister(id));
    }

    #[derive(Debug)]
    struct PendingDriver;

    impl HostIoDriver for PendingDriver {
        fn execute_read<'a>(
            &'a self,
            _pr: PhysicalRead,
        ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
            Box::pin(pending())
        }

        fn drive_sync(
            &self,
            _scheduler: &IoScheduler,
            _max_batch: usize,
        ) -> vortex_error::VortexResult<usize> {
            unreachable!()
        }
    }

    #[test]
    fn cancelling_async_drive_releases_all_submitted_reads() {
        let scheduler = Arc::new(IoScheduler::default());
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut objects = Vec::new();
        for path in ["pending-a", "pending-b"] {
            let object = scheduler.register(ObjectSpec::nvme(path, Some(64)));
            objects.push(object);
            let _ = session.submit(
                ReadTarget::new(object, ByteRead::range(0, 64)),
                IoIntent::Fetch(FetchPriority::Normal),
            );
        }
        scope.flush(&mut session);
        let mut drive = PendingDriver.drive_async(&scheduler, 2);
        assert!(
            drive
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        let before = scheduler.resource_snapshot();
        assert_eq!((before.in_flight_reads, before.in_flight_bytes), (2, 128));
        assert!(scheduler.unregister(objects[0]));
        assert_eq!(scheduler.in_flight_reads(), 2);
        drop(drive);
        let after = scheduler.resource_snapshot();
        assert_eq!((after.in_flight_reads, after.in_flight_bytes), (0, 0));
        let mut completions = Vec::new();
        assert_eq!(session.poll_completions(&mut completions), 2);
        assert!(completions.iter().all(|c| c.result.is_err()));
    }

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
            priority: DispatchPriority::Demand,
            placement: MemoryPlacement::Host,
        };

        // 1. Aligned interior range (`Alignment::new(64)`)
        let align64 = Alignment::new(64);
        let res1 = match driver
            .execute_read_sync(&make_pr(1, ByteRead::range_aligned(137, 4_096, align64)))
        {
            Some(Ok(r)) => r,
            other => unreachable!("expected aligned range read success, got {other:?}"),
        };
        let host1 = res1.bytes.as_host();
        assert_eq!(host1.as_slice(), &payload[137..137 + 4_096]);
        assert!(host1.is_aligned(align64));
        assert_eq!(res1.object_len_bytes, None);

        // 2. Zero-length read (`len == 0`) with 64-byte alignment
        let res_zero =
            match driver.execute_read_sync(&make_pr(2, ByteRead::range_aligned(500, 0, align64))) {
                Some(Ok(r)) => r,
                other => unreachable!("expected zero-length read success, got {other:?}"),
            };
        assert!(res_zero.bytes.is_empty());
        assert!(res_zero.bytes.as_host().is_aligned(align64));

        // 3. Suffix read (`ByteRead::suffix(512)`)
        let res_suf = match driver.execute_read_sync(&make_pr(3, ByteRead::suffix(512))) {
            Some(Ok(r)) => r,
            other => unreachable!("expected suffix read success, got {other:?}"),
        };
        assert_eq!(
            res_suf.bytes.as_host().as_slice(),
            &payload[payload.len() - 512..]
        );
        assert_eq!(res_suf.object_len_bytes, Some(16_384));

        // 4. Read extending past EOF must fail cleanly without uninitialized exposure!
        let eof_res = driver.execute_read_sync(&make_pr(4, ByteRead::range(16_000, 1_024)));
        assert!(
            matches!(eof_res, Some(Err(_))),
            "expected UnexpectedEof error when reading past EOF, got {eof_res:?}"
        );

        // 5. Partial-read loop verification via Unix FIFO / pipe (`pread` not seekable on pipes,
        //    so verify overflow offset rejection cleanly as well).
        let overflow_res = driver.execute_read_sync(&make_pr(5, ByteRead::range(u64::MAX - 4, 16)));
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
