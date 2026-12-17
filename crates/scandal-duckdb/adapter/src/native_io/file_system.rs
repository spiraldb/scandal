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
use scandal::io::PhysicalReadResult;
use scandal::io::{ObjectId, ObjectIdentity, ObjectRevision};
use vortex::array::memory::MemorySessionExt;
use vortex::buffer::BufferMut;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;
use vortex::session::VortexSession;
use vortex_utils::aliases::hash_map::HashMap;

use super::NATIVE_IO_STATS;
use super::ObjectReader;
use super::read_resolved;
use super::read_with;
use crate::cpp;
use crate::duckdb::check_vx_error;

/// The most exclusive non-local handles a query keeps open between reads.
const MAX_IDLE_FILES: usize = 2048;
const LOCAL_SHARDS: usize = 64;
const MAX_LOCAL_FILES_PER_SHARD: usize = 32;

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
type LocalSharedEntries = Vec<(ObjectId, Arc<SharedLocalFsFile>)>;

#[derive(Default)]
struct LocalSharedShard {
    slots: ArcSwap<LocalSharedEntries>,
    write: Mutex<()>,
}

pub(crate) struct DuckDbFileSystem {
    client_context: ClientContextPtr,
    expected: Option<(ObjectRevision, u64)>,
    session: VortexSession,
    /// Lock-free sharded cache of parallel-safe local handles (`pread` / `OVERLAPPED`).
    local_shared: [LocalSharedShard; LOCAL_SHARDS],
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
    pub(crate) unsafe fn new(
        client_context: cpp::duckdb_client_context,
        session: VortexSession,
    ) -> Self {
        Self {
            client_context: ClientContextPtr(client_context),
            expected: None,
            session,
            local_shared: std::array::from_fn(|_| LocalSharedShard::default()),
            idle: Mutex::default(),
        }
    }

    #[inline]
    fn local_shard(&self, object_id: ObjectId) -> &LocalSharedShard {
        let idx = (object_id.0 as usize) & (LOCAL_SHARDS - 1);
        &self.local_shared[idx]
    }

    fn insert_local_shared(
        &self,
        object_id: ObjectId,
        shared: SharedLocalFsFile,
    ) -> Arc<SharedLocalFsFile> {
        let shard = self.local_shard(object_id);
        let (handle, evicted) = {
            let _guard = shard.write.lock();
            let current = shard.slots.load();
            if let Some((_, existing)) = current.iter().find(|(id, _)| *id == object_id) {
                (Arc::clone(existing), None)
            } else {
                let shared = Arc::new(shared);
                let mut next = (**current).clone();
                let old = (next.len() >= MAX_LOCAL_FILES_PER_SHARD).then(|| next.remove(0));
                next.push((object_id, Arc::clone(&shared)));
                shard.slots.store(Arc::new(next));
                (shared, old)
            }
        };
        drop(evicted);
        handle
    }

    fn evict_local_on_err(&self, object_id: ObjectId, broken: *const SharedLocalFsFile) {
        let shard = self.local_shard(object_id);
        let removed = {
            let _guard = shard.write.lock();
            let current = shard.slots.load();
            if let Some(pos) = current
                .iter()
                .position(|(id, existing)| *id == object_id && Arc::as_ptr(existing) == broken)
            {
                let mut next = (**current).clone();
                let old = next.swap_remove(pos);
                shard.slots.store(Arc::new(next));
                Some(old)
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

    /// Check a candidate hit on a fresh handle and reuse it on a miss.
    /// Cold opens learn the tag from the handle that served Scandal's read.
    pub(crate) fn footer_version(
        &self,
        id: ObjectId,
        validate: Option<&str>,
    ) -> VortexResult<Option<(ObjectRevision, u64)>> {
        let file = match validate {
            Some(path) => FsFile::open(self.client_context.0, path)?,
            None => match self.take_idle_exclusive(id) {
                Some(opened) => opened,
                None => return Ok(None),
            },
        };
        let version = file
            .version()?
            .map(|revision| file.size().map(|len| (revision, len)))
            .transpose()?;
        self.give_back_exclusive(id, file);
        Ok(version)
    }

    /// Preserve metadata preconditions without pinning open OS FDs or
    /// serializing unversioned non-parallel-safe handles.
    pub(crate) fn snapshot(
        &self,
        id: ObjectId,
        identity: &ObjectIdentity,
    ) -> VortexResult<Option<SnapshotReader>> {
        let is_local = self
            .local_shard(id)
            .slots
            .load()
            .iter()
            .any(|(object, _)| *object == id);
        if is_local {
            return Ok(LocalStamp::from_path(&identity.location).ok().map(|stamp| {
                SnapshotReader::Local(self.session.clone(), identity.clone(), stamp)
            }));
        }
        if let Some(file) = self.take_idle_exclusive(id) {
            if let Some(revision) = file.version()? {
                let size = file.size()?;
                self.give_back_exclusive(id, file);
                return Ok(Some(SnapshotReader::Version(
                    self.session.clone(),
                    identity.clone(),
                    revision,
                    size,
                )));
            }
            self.give_back_exclusive(id, file);
        }
        Ok(None)
    }

    fn read_shared(
        &self,
        object_id: ObjectId,
        shared: &SharedLocalFsFile,
        read: ByteRead,
    ) -> VortexResult<PhysicalReadResult> {
        let result = shared.read_at(&self.session, read);
        if result.is_err() {
            self.evict_local_on_err(object_id, shared as *const SharedLocalFsFile);
        }
        result
    }

    fn read_exclusive(
        &self,
        object_id: ObjectId,
        file: FsFile,
        read: ByteRead,
    ) -> VortexResult<PhysicalReadResult> {
        // Keep initialized storage for third-party filesystems, which return no byte count.
        let result = file.read(&self.session, read);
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
        identity: &ObjectIdentity,
        read: ByteRead,
    ) -> VortexResult<PhysicalReadResult> {
        // OpenFile and positional Read take no revision precondition. A
        // handle's optional version tag cannot pin reads across reopens.
        if identity.revision.is_pinned() || !identity.scope.is_empty() {
            vortex_bail!("pinned or scoped objects require a reader that resolves their identity");
        }
        let guard = self.local_shard(object_id).slots.load();
        if let Some((_, shared)) = guard.iter().find(|(id, _)| *id == object_id) {
            return self.read_shared(object_id, shared, read);
        }
        drop(guard);
        if let Some(file) = self.take_idle_exclusive(object_id) {
            return self.read_exclusive(object_id, file, read);
        }

        let opened = FsFile::open(self.client_context.0, &identity.location)?;
        if let Some((expected_identity, expected)) = &self.expected
            && identity == expected_identity
        {
            match expected {
                ExpectedObject::Version(revision, size) => {
                    if opened.version()?.as_ref() != Some(revision) || opened.size()? != *size {
                        vortex_bail!("object changed since DuckDB bound its statistics");
                    }
                }
                ExpectedObject::Local(stamp) => {
                    let current = LocalStamp::from_path(&identity.location).map_err(|e| {
                        vortex_err!("failed to stat bound file {}: {e}", identity.location)
                    })?;
                    if &current != stamp {
                        vortex_bail!("object changed since DuckDB bound its statistics");
                    }
                }
            }
        }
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

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct LocalStamp {
    len: u64,
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    mtime: Option<std::time::SystemTime>,
}

impl LocalStamp {
    fn from_path(path: &str) -> std::io::Result<Self> {
        let meta = std::fs::metadata(path)?;
        #[cfg(unix)]
        let (dev, ino) = {
            use std::os::unix::fs::MetadataExt;
            (meta.dev(), meta.ino())
        };
        Ok(Self {
            len: meta.len(),
            #[cfg(unix)]
            dev,
            #[cfg(unix)]
            ino,
            mtime: meta.modified().ok(),
        })
    }
}

#[derive(Clone)]
enum ExpectedObject {
    Version(ObjectRevision, u64),
    Local(LocalStamp),
}

pub(crate) enum SnapshotReader {
    Local(VortexSession, ObjectIdentity, LocalStamp),
    Version(VortexSession, ObjectIdentity, ObjectRevision, u64),
}

impl SnapshotReader {
    /// # Safety
    /// The execution's client context must outlive the returned reader.
    pub(crate) unsafe fn for_execution(
        &self,
        context: cpp::duckdb_client_context,
    ) -> Arc<dyn ObjectReader> {
        let reader = match self {
            Self::Local(session, identity, stamp) => {
                // SAFETY: the caller guarantees the execution context lifetime.
                let mut r = unsafe { DuckDbFileSystem::new(context, session.clone()) };
                r.expected = Some((identity.clone(), ExpectedObject::Local(stamp.clone())));
                r
            }
            Self::Version(session, identity, revision, size) => {
                // SAFETY: the caller guarantees the execution context lifetime.
                let mut r = unsafe { DuckDbFileSystem::new(context, session.clone()) };
                r.expected = Some((
                    identity.clone(),
                    ExpectedObject::Version(revision.clone(), *size),
                ));
                r
            }
        };
        Arc::new(reader)
    }
}

impl SharedLocalFsFile {
    fn read_at(&self, session: &VortexSession, read: ByteRead) -> VortexResult<PhysicalReadResult> {
        read_resolved(
            read,
            || self.0.size(),
            |offset, len, alignment| {
                let mut buffer =
                    BufferMut::<u8>::with_capacity_aligned_in(len, alignment, session.allocator());
                let dst = &mut buffer.spare_capacity_mut()[..len];
                // SAFETY: SharedLocalFsFile guarantees exact local positional reads.
                // Publish the writable bytes only after DuckDB confirms success.
                unsafe {
                    self.0.read_at(dst.as_mut_ptr().cast(), len, offset)?;
                    buffer.set_len(len);
                }
                Ok(buffer)
            },
        )
    }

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
    fn read(&self, session: &VortexSession, read: ByteRead) -> VortexResult<PhysicalReadResult> {
        read_with(
            session,
            read,
            || self.size(),
            // SAFETY: the slice is writable for the duration of this synchronous call.
            |buffer, offset| unsafe { self.read_at(buffer.as_mut_ptr(), buffer.len(), offset) },
        )
    }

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

    fn version(&self) -> VortexResult<Option<ObjectRevision>> {
        let mut error = ptr::null_mut();
        let mut tag = ptr::null();
        let mut len = 0;
        // SAFETY: the exclusive live handle owns the returned tag. Copy it
        // into the revision before returning this handle to the idle pool.
        unsafe {
            let _state =
                cpp::duckdb_vx_fs_version(self.0, &raw mut tag, &raw mut len, &raw mut error);
            check_vx_error(error)?;
            if len == 0 {
                return Ok(None);
            }
            let bytes = std::slice::from_raw_parts(tag.cast::<u8>(), len);
            Ok(ObjectRevision::validated(
                std::str::from_utf8(bytes).ok(),
                None,
            ))
        }
    }

    fn size(&self) -> VortexResult<u64> {
        let mut error: cpp::duckdb_vx_error = ptr::null_mut();
        let mut size: cpp::idx_t = 0;
        let state = unsafe { cpp::duckdb_vx_fs_size(self.0, &raw mut size, &raw mut error) };
        unsafe { check_vx_error(error) }?;
        if state != cpp::duckdb_state::DuckDBSuccess {
            vortex_bail!("DuckDB could not determine file size");
        }
        Ok(size)
    }

    /// # Safety
    /// The caller must provide exclusive access to `len` writable bytes until the read returns.
    unsafe fn read_at(&self, dst: *mut u8, len: usize, offset: u64) -> VortexResult<()> {
        let mut error = ptr::null_mut();
        // SAFETY: the handle is live and the caller provides the destination.
        let state = unsafe {
            cpp::duckdb_vx_fs_read(
                self.0,
                dst.cast(),
                len as cpp::idx_t,
                offset,
                &raw mut error,
            )
        };
        // TryWrap can fail without allocating an error message.
        unsafe { check_vx_error(error) }?;
        if state != cpp::duckdb_state::DuckDBSuccess {
            vortex_bail!("DuckDB failed to read {len} bytes at offset {offset}");
        }
        Ok(())
    }
}

impl Drop for FsFile {
    fn drop(&mut self) {
        unsafe { cpp::duckdb_vx_fs_close(self.0) };
        NATIVE_IO_STATS.open_files.fetch_sub(1, Ordering::Relaxed);
    }
}
