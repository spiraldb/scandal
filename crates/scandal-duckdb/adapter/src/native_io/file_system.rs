// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Reading objects through a DuckDB client context's file system.

use crate::scan_v3::is_remote_path;
use crate::table_scan::{FooterBinding, FooterVersion, cacheable_local_version};
use scandal_next::lookup::Entry;
use std::collections::VecDeque;
use std::ffi::c_void;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::ptr;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};

use arc_swap::ArcSwap;
use parking_lot::Mutex;
use scandal::io::ByteRead;
use scandal::io::PhysicalReadResult;
use scandal::io::{ObjectId, ObjectIdentity, ObjectRevision};
use vortex::array::memory::MemorySessionExt;
use vortex::buffer::BufferAllocatorRef;
use vortex::error::VortexResult;
use vortex::error::{vortex_bail, vortex_err};
use vortex::session::VortexSession;
use vortex_utils::aliases::hash_map::HashMap;

use super::NATIVE_IO_STATS;
use super::ObjectReader;
use super::read_resolved;
use super::read_with;
use crate::DuckDbAllocator;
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
    pub(crate) footers: OnceLock<Arc<FooterBinding>>,
    client_context: ClientContextPtr,
    expected: Option<(ObjectIdentity, ObjectRevision, u64)>,
    session: VortexSession,
    local_allocator: BufferAllocatorRef,
    /// Lock-free sharded cache of parallel-safe local handles (`pread` / `OVERLAPPED`).
    local_shared: [LocalSharedShard; LOCAL_SHARDS],
    /// Idle exclusive handles for non-parallel-safe filesystems, keyed by `ObjectId`.
    idle: Mutex<IdleExclusivePool>,
}

/// Handle-backed local file identity obtained directly via DuckDB's `FileSystem::Stats(handle)`
/// on an open descriptor (eliminating path-based `stat`/`open` TOCTOU races).
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct LocalFileIdentity {
    pub(crate) len: u64,
    pub(crate) mtime_us: i64,
    pub(crate) dev: u64,
    pub(crate) ino: u64,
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
            footers: OnceLock::new(),
            local_allocator: DuckDbAllocator::for_read(session.allocator()),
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
            Some(path) => FsFile::open_path(self.client_context.0, path)?,
            None => match self.take_idle_exclusive(id) {
                Some(opened) => opened,
                None => return Ok(None),
            },
        };
        let version = file
            .revision()?
            .map(|revision| file.size().map(|len| (revision, len)))
            .transpose()?;
        self.give_back_exclusive(id, file);
        Ok(version)
    }

    /// Preserve `SharedLocalFsFile` handles and versioned remote preconditions,
    /// while declining unversioned non-parallel-safe handles so execution keeps
    /// parallel handles and error eviction.
    pub(crate) fn snapshot(
        &self,
        id: ObjectId,
        identity: &ObjectIdentity,
    ) -> VortexResult<Option<SnapshotReader>> {
        let local = self
            .local_shard(id)
            .slots
            .load()
            .iter()
            .find(|(object, _)| *object == id)
            .map(|(_, f)| Arc::clone(f));
        if let Some(file) = local {
            return Ok(Some(SnapshotReader::Pinned(Arc::new(HandleReader {
                file,
                allocator: self.local_allocator.clone(),
                identity: identity.clone(),
            }))));
        }
        if let Some(file) = self.take_idle_exclusive(id) {
            if let Some(revision) = file.revision()? {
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

    /// Returns true iff `path` is safe to stat directly on the host OS without
    /// bypassing DuckDB custom/virtual filesystems or `allowed_directories`/`allowed_paths`.
    pub(crate) fn can_stat_local(&self, path: &str) -> bool {
        // SAFETY: `self.client_context.0` is live for the duration of bind/validation.
        unsafe {
            cpp::duckdb_vx_fs_can_stat_local(
                self.client_context.0,
                path.as_ptr().cast(),
                path.len(),
            )
        }
    }

    /// Validate or capture a local file's handle-backed stat identity through
    /// DuckDB's `FileSystem`.
    ///
    /// When `validate` is `Some(path)`, opens and pins the handle in
    /// `local_shared` first so both a cache hit (pinned `SnapshotReader`) and
    /// a cache miss (`format.open`) read from the exact descriptor that was
    /// stat-validated, eliminating any `stat` -> `open` TOCTOU race.
    pub(crate) fn local_footer_identity(
        &self,
        id: ObjectId,
        validate: Option<&str>,
    ) -> VortexResult<Option<LocalFileIdentity>> {
        if let Some(existing) = self
            .local_shard(id)
            .slots
            .load()
            .iter()
            .find(|(object, _)| *object == id)
            .map(|(_, f)| Arc::clone(f))
        {
            return existing.local_stats();
        }
        let Some(path) = validate else {
            return Ok(None);
        };
        let opened = FsFile::open_path(self.client_context.0, path)?;
        match SharedLocalFsFile::try_from_fs_file(opened) {
            Ok(shared) => {
                let handle = self.insert_local_shared(id, shared);
                handle.local_stats()
            }
            Err(exclusive) => {
                self.give_back_exclusive(id, exclusive);
                Ok(None)
            }
        }
    }

    fn read_shared(
        &self,
        object_id: ObjectId,
        shared: &SharedLocalFsFile,
        read: ByteRead,
    ) -> VortexResult<PhysicalReadResult> {
        let result = shared.0.local_read(&self.local_allocator, read);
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
        let result = file.read_bytes(&self.session, read);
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
        self.read_checked(
            object_id,
            identity,
            read,
            self.expected.as_ref().map(|(id, v, n)| (id, v, *n)),
        )
    }
}

impl DuckDbFileSystem {
    fn read_checked(
        &self,
        object_id: ObjectId,
        identity: &ObjectIdentity,
        read: ByteRead,
        expected: Option<(&ObjectIdentity, &ObjectRevision, u64)>,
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

        let opened = FsFile::open_path(self.client_context.0, &identity.location)?;
        if let Some((expected_identity, revision, size)) = expected
            && identity == expected_identity
            && (opened.revision()?.as_ref() != Some(revision) || opened.size()? != size)
        {
            vortex_bail!(
                "object changed since DuckDB bound its statistics: {}",
                identity.location
            );
        }
        if let Some(footers) = self.footers.get() {
            let version = if is_remote_path(&identity.location) {
                opened
                    .revision()?
                    .map(|rev| opened.size().map(|len| FooterVersion::Remote(rev, len)))
                    .transpose()?
            } else {
                opened.local_stats()?.and_then(cacheable_local_version)
            };
            footers.observe(object_id, version)?;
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

pub(crate) struct ClientContextPtr(pub(crate) cpp::duckdb_client_context);

// SAFETY: a DuckDB `ClientContext` is shared by the threads of its queries, and its file system
// is safe to open files from on any of them.
unsafe impl Send for ClientContextPtr {}
// SAFETY: see `Send`.
unsafe impl Sync for ClientContextPtr {}

impl ClientContextPtr {
    pub(crate) fn list(&self, path: &str) -> VortexResult<Vec<Entry>> {
        #[cfg(feature = "_test-harness")]
        NATIVE_IO_STATS
            .path_requests
            .fetch_add(1, Ordering::Relaxed);
        unsafe extern "C-unwind" fn append(output: *mut c_void, raw: *const cpp::duckdb_vx_entry) {
            // SAFETY: the synchronous caller lends its result and one entry for this callback.
            let entries = unsafe { &mut *output.cast::<VortexResult<Vec<Entry>>>() };
            let entry = unsafe { &*raw };
            if let Ok(paths) = entries {
                let bytes =
                    unsafe { std::slice::from_raw_parts(entry.path.cast::<u8>(), entry.len) };
                let revision = (!entry.revision.is_null()).then(|| unsafe {
                    std::slice::from_raw_parts(entry.revision.cast::<u8>(), entry.revision_len)
                        .to_vec()
                });
                match str::from_utf8(bytes) {
                    Ok(path) => paths.push(Entry {
                        path: path.to_owned(),
                        size: entry.has_size.then_some(entry.size),
                        modified_ms: entry.has_time.then_some(entry.modified_ms),
                        revision,
                    }),
                    Err(e) => *entries = Err(vortex_err!("invalid UTF-8 path: {e}")),
                }
            }
        }
        let mut entries: VortexResult<Vec<Entry>> = Ok(Vec::new());
        let mut error = ptr::null_mut();
        // SAFETY: path and output live until the synchronous listing finishes.
        let state = unsafe {
            cpp::duckdb_vx_list(
                self.0,
                path.as_ptr().cast(),
                path.len(),
                (&raw mut entries).cast(),
                Some(append),
                &raw mut error,
            )
        };
        unsafe { check_vx_error(error) }?;
        if state != cpp::duckdb_state::DuckDBSuccess {
            vortex_bail!("DuckDB could not list {path}");
        }
        entries
    }

    pub(crate) fn path_size(&self, path: &str) -> VortexResult<Option<u64>> {
        #[cfg(feature = "_test-harness")]
        NATIVE_IO_STATS
            .path_requests
            .fetch_add(1, Ordering::Relaxed);
        let mut exists = false;
        let mut error = ptr::null_mut();
        let mut size = 0;
        // SAFETY: DuckDB holds the context and the path throughout this call.
        let state = unsafe {
            cpp::duckdb_vx_path_size(
                self.0,
                path.as_ptr().cast(),
                path.len(),
                &raw mut size,
                &raw mut exists,
                &raw mut error,
            )
        };
        unsafe { check_vx_error(error) }?;
        if state != cpp::duckdb_state::DuckDBSuccess {
            vortex_bail!("DuckDB could not check {path}");
        }
        Ok(exists.then_some(size))
    }
}

/// A `LocalFileSystem` `FsFile` proven by C++ (`duckdb_vx_fs_is_local_parallel_safe`) to be a
/// concrete, uncompressed, on-disk handle opened with `FILE_FLAGS_PARALLEL_ACCESS`, whose
/// positional `Read(buffer, nr_bytes, location)` (`pread` / `OVERLAPPED`) and `GetFileSize()` are
/// stateless and safe to invoke concurrently across threads.
pub(crate) struct SharedLocalFsFile(FsFile);

/// The cache, footer recipe and reads all use this same observation.
/// The version survives eviction of a scan handle.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Snapshot(FooterVersion, Option<(std::time::SystemTime, u64, u64)>);

impl Snapshot {
    pub(crate) fn open(context: &ClientContextPtr, path: &str) -> VortexResult<(FsFile, Self)> {
        let file = FsFile::open_path(context.0, path)?;
        let snapshot = Self::observe(&file, path)?;
        #[cfg(unix)]
        if let FooterVersion::Local(meta) = &snapshot.0 {
            let id = file
                .local_stats()?
                .ok_or_else(|| vortex_err!("no stable identity for {path}"))?;
            if (meta.dev, meta.ino) != (id.dev, id.ino) {
                vortex_bail!("file changed while opening {path}")
            }
        }
        Ok((file, snapshot))
    }

    pub(crate) fn observe(file: &FsFile, path: &str) -> VortexResult<Self> {
        if !file.is_local_parallel_safe() {
            let version = file
                .revision()?
                .ok_or_else(|| vortex_err!("no stable version for {path}"))?;
            return Ok(Self(FooterVersion::Remote(version, file.size()?), None));
        }
        #[cfg(unix)]
        return Self::at_path(path);
        #[cfg(not(unix))]
        Ok(Self(
            FooterVersion::Local(
                file.local_stats()?
                    .ok_or_else(|| vortex_err!("no stable identity for {path}"))?,
            ),
            None,
        ))
    }

    pub(crate) fn check_local(_context: &ClientContextPtr, path: &str) -> VortexResult<Self> {
        #[cfg(unix)]
        return Self::at_path(path);
        #[cfg(not(unix))]
        Ok(Self::open(_context, path)?.1)
    }

    #[cfg(unix)]
    fn at_path(path: &str) -> VortexResult<Self> {
        // DuckDB identifies the opened inode but Stats lacks ctime.
        // Once matched, the held descriptor keeps that same inode.
        let meta = std::fs::metadata(path).map_err(|e| vortex_err!("{path}: {e}"))?;
        let version = LocalFileIdentity {
            len: meta.len(),
            mtime_us: meta
                .mtime()
                .saturating_mul(1_000_000)
                .saturating_add(meta.mtime_nsec() / 1000),
            dev: meta.dev(),
            ino: meta.ino(),
        };
        Ok(Self(
            FooterVersion::Local(version),
            Some((
                meta.modified()?,
                meta.ctime() as u64,
                meta.ctime_nsec() as u64,
            )),
        ))
    }

    pub(crate) fn len(&self) -> u64 {
        match &self.0 {
            FooterVersion::Local(id) => id.len,
            FooterVersion::Remote(_, len) => *len,
        }
    }

    pub(crate) fn position_revision(&self) -> Vec<u8> {
        match (&self.0, self.1) {
            (FooterVersion::Local(id), Some((modified, sec, ns))) => {
                scandal_next::files::local_revision(
                    id.len,
                    modified,
                    [id.dev, id.ino, sec, ns],
                    std::time::SystemTime::now(),
                )
            }
            (FooterVersion::Remote(version, len), _) => {
                scandal_next::files::object_revision(*len, version)
            }
            _ => vec![],
        }
    }

    pub(crate) fn revision(&self, connection: u64) -> Vec<u8> {
        // Cache entries belong to the connection. Saved positions do not.
        let mut key = self.position_revision();
        if !key.is_empty() {
            key.extend_from_slice(&connection.to_le_bytes());
        }
        key
    }

    pub(crate) fn local(&self) -> bool {
        matches!(self.0, FooterVersion::Local(_))
    }
}

pub(crate) enum SnapshotReader {
    Pinned(Arc<HandleReader>),
    Version(VortexSession, ObjectIdentity, ObjectRevision, u64),
}

impl SnapshotReader {
    pub(crate) fn revision(&self, connection: u64) -> Option<Vec<u8>> {
        match self {
            Self::Pinned(reader) => {
                let id = reader.file.local_stats().ok()??;
                cacheable_local_version(id)?;
                Some(
                    format!(
                        "pinned:{connection}:{:?}",
                        (id.dev, id.ino, id.len, id.mtime_us)
                    )
                    .into_bytes(),
                )
            }
            Self::Version(_, _, revision, len) => Some(
                Snapshot(FooterVersion::Remote(revision.clone(), *len), None).revision(connection),
            ),
        }
    }

    /// # Safety
    /// The execution's client context must outlive the returned reader.
    pub(crate) unsafe fn for_execution(
        &self,
        context: cpp::duckdb_client_context,
    ) -> Arc<dyn ObjectReader> {
        match self {
            Self::Pinned(reader) => Arc::<HandleReader>::clone(reader),
            Self::Version(session, identity, revision, size) => {
                // SAFETY: the caller guarantees the execution context lifetime.
                let mut reader = unsafe { DuckDbFileSystem::new(context, session.clone()) };
                reader.expected = Some((identity.clone(), revision.clone(), *size));
                Arc::new(reader)
            }
        }
    }
}

pub(crate) struct HandleReader {
    file: Arc<SharedLocalFsFile>,
    allocator: BufferAllocatorRef,
    identity: ObjectIdentity,
}

impl ObjectReader for HandleReader {
    fn read(
        &self,
        _: ObjectId,
        identity: &ObjectIdentity,
        read: ByteRead,
    ) -> VortexResult<PhysicalReadResult> {
        if identity != &self.identity {
            vortex_bail!("bound reader cannot serve another object");
        }
        self.file.0.local_read(&self.allocator, read)
    }
}

impl FsFile {
    pub(crate) fn range(
        &self,
        session: &VortexSession,
        allocator: &BufferAllocatorRef,
        read: ByteRead,
    ) -> VortexResult<PhysicalReadResult> {
        if self.is_local_parallel_safe() {
            self.local_read(allocator, read)
        } else {
            self.read_bytes(session, read)
        }
    }

    fn local_read(
        &self,
        allocator: &BufferAllocatorRef,
        read: ByteRead,
    ) -> VortexResult<PhysicalReadResult> {
        read_resolved(
            read,
            || self.size(),
            |offset, len, alignment| {
                let mut buffer = allocator.with_capacity_aligned::<u8>(len, alignment);
                let dst = &mut buffer.spare_capacity_mut()[..len];
                // SAFETY: SharedLocalFsFile guarantees exact local positional reads.
                // Publish the writable bytes only after DuckDB confirms success.
                unsafe {
                    self.read_at(dst.as_mut_ptr().cast(), len, offset)?;
                    buffer.set_len(len);
                }
                Ok(buffer)
            },
        )
    }
}

impl SharedLocalFsFile {
    pub(crate) fn file(&self) -> &FsFile {
        &self.0
    }

    pub(crate) fn try_from_fs_file(file: FsFile) -> Result<Self, FsFile> {
        if file.is_local_parallel_safe() {
            Ok(Self(file))
        } else {
            Err(file)
        }
    }

    fn local_stats(&self) -> VortexResult<Option<LocalFileIdentity>> {
        self.0.local_stats()
    }
}

// SAFETY: Only constructed via `SharedLocalFsFile::try_from_fs_file`, which requires C++
// `duckdb_vx_fs_is_local_parallel_safe` to prove the concrete `FileHandle` is backed by DuckDB's
// `LocalFileSystem` (uncompressed, on-disk, opened with `FILE_FLAGS_PARALLEL_ACCESS`), where
// positional `FileHandle::Read(buf, len, offset)` uses stateless OS `pread` / `OVERLAPPED`
// `ReadFile` without mutating file-cursor or per-handle state.
unsafe impl Sync for SharedLocalFsFile {}

/// A file open through DuckDB's file system. Closed on drop.
pub(crate) struct FsFile(cpp::duckdb_vx_fs_file);

// SAFETY: a DuckDB file handle may move between threads; it is used by one thread at a time.
unsafe impl Send for FsFile {}

impl FsFile {
    fn read_bytes(
        &self,
        session: &VortexSession,
        read: ByteRead,
    ) -> VortexResult<PhysicalReadResult> {
        read_with(
            session,
            read,
            || self.size(),
            // SAFETY: the slice is writable for the duration of this synchronous call.
            |buffer, offset| unsafe { self.read_at(buffer.as_mut_ptr(), buffer.len(), offset) },
        )
    }

    fn open_path(client_context: cpp::duckdb_client_context, location: &str) -> VortexResult<Self> {
        #[cfg(feature = "_test-harness")]
        NATIVE_IO_STATS
            .path_requests
            .fetch_add(1, Ordering::Relaxed);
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

    fn local_stats(&self) -> VortexResult<Option<LocalFileIdentity>> {
        let mut error = ptr::null_mut();
        let mut len = 0_u64;
        let mut mtime_us = 0_i64;
        let mut dev = 0_u64;
        let mut ino = 0_u64;
        // SAFETY: `self.0` is a live `VortexFsFile` opened by `duckdb_vx_fs_open`.
        let valid = unsafe {
            cpp::duckdb_vx_fs_local_stats(
                self.0,
                &raw mut len,
                &raw mut mtime_us,
                &raw mut dev,
                &raw mut ino,
                &raw mut error,
            )
        };
        unsafe { check_vx_error(error) }?;
        Ok(valid.then_some(LocalFileIdentity {
            len,
            mtime_us,
            dev,
            ino,
        }))
    }

    fn revision(&self) -> VortexResult<Option<ObjectRevision>> {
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
        if cfg!(any(test, feature = "_test-harness")) {
            NATIVE_IO_STATS.file_reads.fetch_add(1, Ordering::Relaxed);
            NATIVE_IO_STATS
                .file_bytes
                .fetch_add(len as u64, Ordering::Relaxed);
        }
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
