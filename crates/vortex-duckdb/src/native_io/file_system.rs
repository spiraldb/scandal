// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Reading objects through a DuckDB client context's file system.

use std::collections::VecDeque;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use parking_lot::Mutex;
use scandal::io::ByteRead;
use scandal::io::ReadResult;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;

use super::NATIVE_IO_STATS;
use super::ObjectReader;
use super::read_with;
use crate::cpp;
use crate::duckdb::check_vx_error;

/// The most handles a query keeps open between reads.
const MAX_IDLE_FILES: usize = 256;

/// Reads objects through the file system of one query's client context, which outlives every
/// read of the query.
///
/// - **Local files** (`!is_remote_path(location)`): opened once with
///   `FILE_FLAGS_READ | FILE_FLAGS_PARALLEL_ACCESS` and shared across concurrent reader threads via
///   [`SharedLocalFsFile`] (`pread` / `OVERLAPPED` positional reads), bounded to [`MAX_IDLE_FILES`]
///   LRU entries so 100-file ClickBench scans open each file once instead of thrashing `open`/`close`.
/// - **Remote URLs** (`s3://`, `http://`, `gs://`, etc.): checked out exclusively per read from
///   `idle` (up to [`MAX_IDLE_FILES`] LRU entries) so stateful HTTP/object-store handles are never
///   shared concurrently across threads.
pub(crate) struct DuckDbFileSystem {
    client_context: ClientContextPtr,
    /// Shared stateless positional-read handles for local files, least recently used first.
    local_shared: Mutex<VecDeque<(Arc<str>, Arc<SharedLocalFsFile>)>>,
    /// Idle exclusive handles for remote URLs, least recently used first.
    idle: Mutex<VecDeque<(Arc<str>, FsFile)>>,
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
            local_shared: Mutex::default(),
            idle: Mutex::default(),
        }
    }

    fn get_or_open_local(&self, location: &str) -> VortexResult<Arc<SharedLocalFsFile>> {
        {
            let mut local = self.local_shared.lock();
            if let Some(at) = local.iter().rposition(|(path, _)| &**path == location) {
                let handle = Arc::clone(&local[at].1);
                if at + 1 < local.len()
                    && let Some(entry) = local.remove(at)
                {
                    local.push_back(entry);
                }
                return Ok(handle);
            }
        }

        let opened = FsFile::open(self.client_context.0, location)?;
        let (handle, duplicate, evicted) = {
            let mut local = self.local_shared.lock();
            if let Some(at) = local.iter().rposition(|(path, _)| &**path == location) {
                let winner = Arc::clone(&local[at].1);
                if at + 1 < local.len()
                    && let Some(entry) = local.remove(at)
                {
                    local.push_back(entry);
                }
                (winner, Some(opened), None)
            } else {
                let shared = Arc::new(SharedLocalFsFile(opened));
                local.push_back((Arc::from(location), Arc::clone(&shared)));
                let evicted = (local.len() > MAX_IDLE_FILES).then(|| local.pop_front());
                (shared, None, evicted)
            }
        };
        drop(duplicate);
        drop(evicted);
        Ok(handle)
    }

    fn evict_local_on_err(&self, location: &str, broken: &Arc<SharedLocalFsFile>) {
        let removed = {
            let mut local = self.local_shared.lock();
            local
                .iter()
                .rposition(|(path, entry)| &**path == location && Arc::ptr_eq(entry, broken))
                .and_then(|at| local.remove(at))
        };
        drop(removed);
    }

    fn take_remote(&self, location: &str) -> VortexResult<FsFile> {
        let idle = {
            let mut idle = self.idle.lock();
            idle.iter()
                .rposition(|(path, _)| &**path == location)
                .and_then(|at| idle.remove(at))
        };
        match idle {
            Some((_, file)) => Ok(file),
            None => FsFile::open(self.client_context.0, location),
        }
    }

    fn give_back_remote(&self, location: &str, file: FsFile) {
        let closed = {
            let mut idle = self.idle.lock();
            idle.push_back((Arc::from(location), file));
            (idle.len() > MAX_IDLE_FILES).then(|| idle.pop_front())
        };
        // Closing a file can take I/O, so it happens outside the lock.
        drop(closed);
    }
}

impl ObjectReader for DuckDbFileSystem {
    fn read(&self, location: &str, read: ByteRead) -> VortexResult<ReadResult> {
        if !crate::scan_v3::is_remote_path(location) {
            let shared = self.get_or_open_local(location)?;
            let result = read_with(
                read,
                || shared.0.size(),
                |buffer, offset| shared.0.read(buffer, offset),
            );
            if result.is_err() {
                self.evict_local_on_err(location, &shared);
            }
            return result;
        }

        let file = self.take_remote(location)?;
        let result = read_with(
            read,
            || file.size(),
            |buffer, offset| file.read(buffer, offset),
        );
        if result.is_ok() {
            self.give_back_remote(location, file);
        }
        result
    }
}

struct ClientContextPtr(cpp::duckdb_client_context);

// SAFETY: a DuckDB `ClientContext` is shared by the threads of its queries, and its file system
// is safe to open files from on any of them.
unsafe impl Send for ClientContextPtr {}
// SAFETY: see `Send`.
unsafe impl Sync for ClientContextPtr {}

/// A local-filesystem `FsFile` opened with `FILE_FLAGS_READ | FILE_FLAGS_PARALLEL_ACCESS` whose
/// positional `Read(buffer, nr_bytes, location)` (`pread` / `OVERLAPPED`) and `GetFileSize()` are
/// stateless and safe to invoke concurrently across threads.
struct SharedLocalFsFile(FsFile);

// SAFETY: Constructed exclusively for local filesystem paths (`!is_remote_path(location)`), where
// DuckDB's `LocalFileSystem` opens with `FILE_FLAGS_READ | FILE_FLAGS_PARALLEL_ACCESS` and services
// positional `FileHandle::Read(buf, len, offset)` via stateless OS `pread` / `OVERLAPPED` `ReadFile`
// without mutating file-cursor or per-handle state.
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
