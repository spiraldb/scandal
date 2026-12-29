// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Reading objects through a DuckDB client context's file system.

use scandal_next::io::ObjectRevision;
use scandal_next::lookup::Entry;
use scandal_next::plan::Span;
use std::ffi::c_void;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::ptr;
use std::sync::atomic::Ordering;
use vortex::array::memory::MemorySessionExt;
use vortex::buffer::{Alignment, BufferAllocatorRef, BufferMut, ByteBuffer};
use vortex::error::VortexResult;
use vortex::error::{vortex_bail, vortex_err};
use vortex::session::VortexSession;

use super::NATIVE_IO_STATS;
use crate::cpp;
use crate::duckdb::check_vx_error;

#[derive(Clone, PartialEq, Eq)]
enum FooterVersion {
    Remote(ObjectRevision, u64),
    Local(LocalFileIdentity),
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

impl FsFile {
    pub(crate) fn range(
        &self,
        session: &VortexSession,
        allocator: &BufferAllocatorRef,
        span: Span,
        alignment: Alignment,
    ) -> VortexResult<ByteBuffer> {
        let len = usize::try_from(span.len)?;
        if self.is_local_parallel_safe() {
            let mut buffer = allocator.with_capacity_aligned::<u8>(len, alignment);
            let dst = &mut buffer.spare_capacity_mut()[..len];
            // SAFETY: The local handle performs exact positional reads.
            // Publish the writable bytes only after DuckDB confirms success.
            unsafe {
                self.read_at(dst.as_mut_ptr().cast(), len, span.offset)?;
                buffer.set_len(len);
            }
            return Ok(buffer.freeze());
        }
        let mut buffer = BufferMut::<u8>::zeroed_aligned_in(len, alignment, session.allocator());
        // SAFETY: The buffer is writable throughout the synchronous call.
        unsafe {
            self.read_at(buffer.as_mut_slice().as_mut_ptr(), len, span.offset)?;
        }
        Ok(buffer.freeze())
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
        // into the revision before reusing this handle.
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
