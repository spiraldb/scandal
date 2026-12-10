// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Reading objects through a DuckDB client context's file system.

use std::collections::VecDeque;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use arc_swap::ArcSwap;
use parking_lot::Mutex;
use scandal::io::ByteRead;
use scandal::io::ObjectId;
use scandal::io::ReadResult;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;
use vortex_utils::aliases::hash_map::HashMap;

use super::NATIVE_IO_STATS;
use super::ObjectReader;
use super::read_with;
use crate::cpp;
use crate::duckdb::check_vx_error;

/// The most exclusive non-local handles a query keeps open between reads.
const MAX_IDLE_FILES: usize = 2048;
const MAX_LOCAL_SHARED_FILES: usize = 1024;

/// Reads objects through the file system of one query's client context, which outlives every
/// read of the query.
///
/// - **Parallel-safe local handles**: when DuckDB's C++ `duckdb_vx_fs_is_local_parallel_safe`
///   proves the opened `FileHandle` is a concrete uncompressed on-disk `LocalFileSystem` handle
///   opened with `FILE_FLAGS_PARALLEL_ACCESS`, it is wrapped in [`SharedLocalFsFile`] (`pread` /
///   `OVERLAPPED` positional reads) and shared across concurrent reader threads (bounded to
///   [`MAX_IDLE_FILES`] LRU entries) so multi-file scans open each file once.
/// - **All other handles** (remote URLs, custom virtual filesystems, compressed streams, pipes):
///   checked out exclusively per read from `idle` (up to [`MAX_IDLE_FILES`] LRU entries) so
///   stateful handles are never shared concurrently across threads.
type LocalSharedSlots = Vec<Option<(ObjectId, Arc<SharedLocalFsFile>)>>;

pub(crate) struct DuckDbFileSystem {
    client_context: ClientContextPtr,
    /// Lock-free `ObjectId`-indexed dense slab of parallel-safe local handles (`pread` / `OVERLAPPED`).
    local_shared: ArcSwap<LocalSharedSlots>,
    /// Serializes rare first-open / error-eviction updates to `local_shared`.
    local_shared_write: Mutex<()>,
    /// Idle exclusive handles for non-parallel-safe filesystems, keyed by `ObjectId`.
    idle: Mutex<IdleExclusivePool>,
}

#[derive(Default)]
struct IdleExclusivePool {
    by_id: HashMap<ObjectId, Vec<FsFile>>,
    lru: VecDeque<ObjectId>,
    total: usize,
}

impl DuckDbFileSystem {
    /// Reads through the file system of `client_context`.
    ///
    /// # Safety
    ///
    /// `client_context` must point to a DuckDB `ClientContext` that outlives this value.
    pub(crate) unsafe fn new(client_context: cpp::duckdb_client_context) -> Self {
        Self {
            client_context: ClientContextPtr(client_context),
            local_shared: ArcSwap::from_pointee(Vec::new()),
            local_shared_write: Mutex::default(),
            idle: Mutex::default(),
        }
    }

    #[inline]
    fn lookup_local_shared(&self, object_id: ObjectId) -> Option<Arc<SharedLocalFsFile>> {
        let idx = usize::try_from(object_id.0).ok()? % MAX_LOCAL_SHARED_FILES;
        let slab = self.local_shared.load();
        slab.get(idx).and_then(|slot| {
            slot.as_ref()
                .filter(|(id, _)| *id == object_id)
                .map(|(_, f)| Arc::clone(f))
        })
    }

    fn insert_local_shared(
        &self,
        object_id: ObjectId,
        shared: SharedLocalFsFile,
    ) -> Arc<SharedLocalFsFile> {
        let Ok(raw_idx) = usize::try_from(object_id.0) else {
            return Arc::new(shared);
        };
        let idx = raw_idx % MAX_LOCAL_SHARED_FILES;
        let (handle, replaced) = {
            let _guard = self.local_shared_write.lock();
            let current = self.local_shared.load();
            if let Some(Some((id, existing))) = current.get(idx)
                && *id == object_id
            {
                (Arc::clone(existing), None)
            } else {
                let shared = Arc::new(shared);
                let mut next = (**current).clone();
                if next.len() <= idx {
                    next.resize(idx + 1, None);
                }
                let old = next[idx].replace((object_id, Arc::clone(&shared)));
                self.local_shared.store(Arc::new(next));
                (shared, old)
            }
        };
        drop(replaced);
        handle
    }

    fn evict_local_on_err(&self, object_id: ObjectId, broken: &Arc<SharedLocalFsFile>) {
        let Ok(raw_idx) = usize::try_from(object_id.0) else {
            return;
        };
        let idx = raw_idx % MAX_LOCAL_SHARED_FILES;
        let removed = {
            let _guard = self.local_shared_write.lock();
            let current = self.local_shared.load();
            if let Some(Some((id, existing))) = current.get(idx)
                && *id == object_id
                && Arc::ptr_eq(existing, broken)
            {
                let mut next = (**current).clone();
                let old = next[idx].take();
                self.local_shared.store(Arc::new(next));
                old
            } else {
                None
            }
        };
        drop(removed);
    }

    fn take_idle_exclusive(&self, object_id: ObjectId) -> Option<FsFile> {
        let mut idle = self.idle.lock();
        let file = idle.by_id.get_mut(&object_id).and_then(Vec::pop)?;
        if idle.by_id.get(&object_id).is_some_and(Vec::is_empty) {
            idle.by_id.remove(&object_id);
        }
        idle.total = idle.total.saturating_sub(1);
        Some(file)
    }

    fn give_back_exclusive(&self, object_id: ObjectId, file: FsFile) {
        let evicted = {
            let mut idle = self.idle.lock();
            idle.by_id.entry(object_id).or_default().push(file);
            idle.lru.push_back(object_id);
            idle.total += 1;
            if idle.lru.len() > MAX_IDLE_FILES * 2 {
                let by_id = &idle.by_id;
                let mut compacted = VecDeque::with_capacity(idle.total);
                for id in idle.lru.iter().copied() {
                    if by_id.contains_key(&id) {
                        compacted.push_back(id);
                    }
                }
                idle.lru = compacted;
            }
            let mut evicted = None;
            while idle.total > MAX_IDLE_FILES {
                let Some(evict_id) = idle.lru.pop_front() else {
                    break;
                };
                if let Some(files) = idle.by_id.get_mut(&evict_id)
                    && let Some(old) = files.pop()
                {
                    idle.total = idle.total.saturating_sub(1);
                    evicted = Some(old);
                    break;
                }
            }
            evicted
        };
        // Closing a file can take I/O, so it happens outside the lock.
        drop(evicted);
    }

    fn read_shared(
        &self,
        object_id: ObjectId,
        shared: &Arc<SharedLocalFsFile>,
        read: ByteRead,
    ) -> VortexResult<ReadResult> {
        let result = read_with(
            read,
            || shared.0.size(),
            |buffer, offset| shared.0.read(buffer, offset),
        );
        if result.is_err() {
            self.evict_local_on_err(object_id, shared);
        }
        result
    }

    fn read_exclusive(
        &self,
        object_id: ObjectId,
        file: FsFile,
        read: ByteRead,
    ) -> VortexResult<ReadResult> {
        let result = read_with(
            read,
            || file.size(),
            |buffer, offset| file.read(buffer, offset),
        );
        if result.is_ok() {
            self.give_back_exclusive(object_id, file);
        }
        result
    }
}

impl ObjectReader for DuckDbFileSystem {
    fn read(
        &self,
        object_id: ObjectId,
        location: &str,
        read: ByteRead,
    ) -> VortexResult<ReadResult> {
        if let Some(shared) = self.lookup_local_shared(object_id) {
            return self.read_shared(object_id, &shared, read);
        }
        if let Some(file) = self.take_idle_exclusive(object_id) {
            return self.read_exclusive(object_id, file, read);
        }

        let opened = FsFile::open(self.client_context.0, location)?;
        match SharedLocalFsFile::try_from_fs_file(opened) {
            Ok(shared) => {
                let shared = self.insert_local_shared(object_id, shared);
                self.read_shared(object_id, &shared, read)
            }
            Err(exclusive) => self.read_exclusive(object_id, exclusive, read),
        }
    }
}

struct ClientContextPtr(cpp::duckdb_client_context);

// SAFETY: a DuckDB `ClientContext` is shared by the threads of its queries, and its file system
// is safe to open files from on any of them.
unsafe impl Send for ClientContextPtr {}
// SAFETY: see `Send`.
unsafe impl Sync for ClientContextPtr {}

/// A `LocalFileSystem` `FsFile` proven by C++ (`duckdb_vx_fs_is_local_parallel_safe`) to be a
/// concrete, uncompressed, on-disk handle opened with `FILE_FLAGS_PARALLEL_ACCESS`, whose
/// positional `Read(buffer, nr_bytes, location)` (`pread` / `OVERLAPPED`) and `GetFileSize()` are
/// stateless and safe to invoke concurrently across threads.
struct SharedLocalFsFile(FsFile);

impl SharedLocalFsFile {
    fn try_from_fs_file(file: FsFile) -> Result<Self, FsFile> {
        if file.is_local_parallel_safe() {
            Ok(Self(file))
        } else {
            Err(file)
        }
    }
}

// SAFETY: Only constructed via `SharedLocalFsFile::try_from_fs_file`, which requires C++
// `duckdb_vx_fs_is_local_parallel_safe` to prove the concrete `FileHandle` is backed by DuckDB's
// `LocalFileSystem` (uncompressed, on-disk, opened with `FILE_FLAGS_PARALLEL_ACCESS`), where
// positional `FileHandle::Read(buf, len, offset)` uses stateless OS `pread` / `OVERLAPPED`
// `ReadFile` without mutating file-cursor or per-handle state.
unsafe impl Sync for SharedLocalFsFile {}

/// A file open through DuckDB's file system. Closed on drop.
struct FsFile(cpp::duckdb_vx_fs_file);

// SAFETY: a DuckDB file handle may move between threads; it is used by one thread at a time.
unsafe impl Send for FsFile {}

impl FsFile {
    fn open(client_context: cpp::duckdb_client_context, location: &str) -> VortexResult<Self> {
        let mut error: cpp::duckdb_vx_error = ptr::null_mut();
        let file = unsafe {
            cpp::duckdb_vx_fs_open(
                client_context,
                location.as_ptr().cast(),
                location.len(),
                &raw mut error,
            )
        };
        unsafe { check_vx_error(error) }?;
        if file.is_null() {
            vortex_bail!("DuckDB could not open {location}");
        }
        let open = NATIVE_IO_STATS.open_files.fetch_add(1, Ordering::Relaxed) + 1;
        NATIVE_IO_STATS
            .peak_open_files
            .fetch_max(open, Ordering::Relaxed);
        Ok(Self(file))
    }

    fn is_local_parallel_safe(&self) -> bool {
        // SAFETY: `self.0` is a live `VortexFsFile` opened by `duckdb_vx_fs_open`.
        unsafe { cpp::duckdb_vx_fs_is_local_parallel_safe(self.0) }
    }

    fn size(&self) -> VortexResult<u64> {
        let mut error: cpp::duckdb_vx_error = ptr::null_mut();
        let mut size: cpp::idx_t = 0;
        let _state = unsafe { cpp::duckdb_vx_fs_size(self.0, &raw mut size, &raw mut error) };
        unsafe { check_vx_error(error) }?;
        Ok(size)
    }

    fn read(&self, buffer: &mut [u8], offset: u64) -> VortexResult<()> {
        let mut error: cpp::duckdb_vx_error = ptr::null_mut();
        let _state = unsafe {
            cpp::duckdb_vx_fs_read(
                self.0,
                buffer.as_mut_ptr().cast(),
                buffer.len() as cpp::idx_t,
                offset,
                &raw mut error,
            )
        };
        unsafe { check_vx_error(error) }
    }
}

impl Drop for FsFile {
    fn drop(&mut self) {
        unsafe { cpp::duckdb_vx_fs_close(self.0) };
        NATIVE_IO_STATS.open_files.fetch_sub(1, Ordering::Relaxed);
    }
}
