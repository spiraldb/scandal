// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Custom C-callback [`HostIoDriver`] bridge (`ScandalIoCallbacks`).

use std::ffi::{CString, c_char, c_void};
use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use scandal::host::HostIoDriver;
use scandal::io::{IoScheduler, ObjectId, PhysicalRead, ReadResult};
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBufferMut};
use vortex_error::{SharedVortexResult, vortex_err};

use crate::error::{FfiResult, ScandalStatus};

/// C callback table for bridging a host engine's VFS or object store into `HostIoDriver`.
///
/// `read_range_fn` and `file_size_fn` must be thread-safe (`Send + Sync`), as ScanDAL
/// may invoke them from worker threads. Return `0` on success, non-zero on error.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct ScandalIoCallbacks {
    pub ctx: *mut c_void,
    pub read_range_fn: Option<
        unsafe extern "C" fn(
            ctx: *mut c_void,
            path: *const c_char,
            offset: u64,
            len: usize,
            out_buf: *mut u8,
        ) -> i32,
    >,
    pub file_size_fn: Option<
        unsafe extern "C" fn(ctx: *mut c_void, path: *const c_char, out_size: *mut u64) -> i32,
    >,
    pub drop_ctx_fn: Option<unsafe extern "C" fn(ctx: *mut c_void)>,
}

// SAFETY: The C host guarantees that `ctx` and the callback function pointers are thread-safe.
#[allow(unsafe_code)]
unsafe impl Send for ScandalIoCallbacks {}
// SAFETY: The C host guarantees that `ctx` and the callback function pointers are thread-safe.
#[allow(unsafe_code)]
unsafe impl Sync for ScandalIoCallbacks {}

impl fmt::Debug for ScandalIoCallbacks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScandalIoCallbacks")
            .field("has_ctx", &(!self.ctx.is_null()))
            .field("has_read_range_fn", &self.read_range_fn.is_some())
            .field("has_file_size_fn", &self.file_size_fn.is_some())
            .field("has_drop_ctx_fn", &self.drop_ctx_fn.is_some())
            .finish()
    }
}

/// [`HostIoDriver`] backed by C host callbacks.
#[derive(Debug)]
pub(crate) struct CallbackIoDriver {
    callbacks: ScandalIoCallbacks,
    paths: RwLock<FxHashMap<ObjectId, Arc<CString>>>,
}

impl CallbackIoDriver {
    pub(crate) fn new(callbacks: ScandalIoCallbacks) -> FfiResult<Self> {
        if callbacks.read_range_fn.is_none() {
            return Err((
                ScandalStatus::InvalidArg,
                "ScandalIoCallbacks.read_range_fn must not be null".to_owned(),
            ));
        }
        if callbacks.file_size_fn.is_none() {
            return Err((
                ScandalStatus::InvalidArg,
                "ScandalIoCallbacks.file_size_fn must not be null".to_owned(),
            ));
        }
        Ok(Self {
            callbacks,
            paths: RwLock::new(FxHashMap::default()),
        })
    }

    pub(crate) fn register_path(&self, id: ObjectId, path: &str) -> FfiResult<()> {
        let c_path = CString::new(path).map_err(|e| {
            (
                ScandalStatus::InvalidArg,
                format!("path contains interior NUL byte: {e}"),
            )
        })?;
        self.paths.write().insert(id, Arc::new(c_path));
        Ok(())
    }

    #[allow(unsafe_code)]
    pub(crate) fn file_size(&self, id: ObjectId) -> FfiResult<u64> {
        let c_path = self.paths.read().get(&id).cloned().ok_or_else(|| {
            (
                ScandalStatus::NotFound,
                format!("unregistered object {id:?}"),
            )
        })?;
        let file_size_fn = self
            .callbacks
            .file_size_fn
            .ok_or_else(|| (ScandalStatus::InvalidArg, "file_size_fn is null".to_owned()))?;
        let mut size: u64 = 0;
        // SAFETY: `c_path` is a valid NUL-terminated CString and `size` is a valid stack pointer.
        let rc = unsafe { file_size_fn(self.callbacks.ctx, c_path.as_ptr(), &raw mut size) };
        if rc != 0 {
            return Err((
                ScandalStatus::Io,
                format!("host file_size_fn failed with code {rc}"),
            ));
        }
        Ok(size)
    }

    #[allow(unsafe_code)]
    pub(crate) fn read_range_sync_raw(
        &self,
        id: ObjectId,
        offset: u64,
        len: usize,
    ) -> SharedVortexResult<BufferHandle> {
        let c_path = self
            .paths
            .read()
            .get(&id)
            .cloned()
            .ok_or_else(|| vortex_err!("unregistered object {id:?}"))?;
        let read_range_fn = self
            .callbacks
            .read_range_fn
            .ok_or_else(|| vortex_err!("read_range_fn is null"))?;

        if len == 0 {
            let mut empty = [0u8; 0];
            // SAFETY: `c_path` is valid, `len` is 0 so `empty.as_mut_ptr()` is not dereferenced.
            let rc = unsafe {
                read_range_fn(
                    self.callbacks.ctx,
                    c_path.as_ptr(),
                    offset,
                    0,
                    empty.as_mut_ptr(),
                )
            };
            if rc != 0 {
                return Err(vortex_err!("host read_range_fn failed with code {rc}").into());
            }
            return Ok(BufferHandle::new_host(
                ByteBufferMut::with_capacity_aligned(0, Alignment::new(64)).freeze(),
            ));
        }

        let mut buf = ByteBufferMut::with_capacity_aligned(len, Alignment::new(64));
        let dst = buf.spare_capacity_mut().as_mut_ptr().cast::<u8>();
        // SAFETY: `c_path` is valid, and `dst` points to `len` writable bytes of 64B-aligned capacity.
        let rc = unsafe { read_range_fn(self.callbacks.ctx, c_path.as_ptr(), offset, len, dst) };
        if rc != 0 {
            return Err(vortex_err!("host read_range_fn failed with code {rc}").into());
        }
        // SAFETY: `read_range_fn` returned 0, indicating it initialized all `len` bytes in `dst`.
        unsafe { buf.set_len(len) };
        Ok(BufferHandle::new_host(buf.freeze()))
    }

    fn exec_sync_one(&self, pr: &PhysicalRead) -> SharedVortexResult<ReadResult> {
        match pr.read {
            scandal::io::ByteRead::Range { offset, .. } => {
                let len = pr.read.len();
                let buffer = self.read_range_sync_raw(pr.object, offset, len)?;
                Ok(ReadResult::new(buffer, None))
            }
            scandal::io::ByteRead::Suffix { len, .. } => {
                let size = self
                    .file_size(pr.object)
                    .map_err(|(_, msg)| vortex_err!("{msg}"))?;
                let want = u64::from(len).min(size);
                let offset = size.saturating_sub(want);
                let read_len = usize::try_from(want).unwrap_or(usize::MAX);
                let buffer = self.read_range_sync_raw(pr.object, offset, read_len)?;
                Ok(ReadResult::new(buffer, Some(size)))
            }
        }
    }
}

impl Drop for CallbackIoDriver {
    #[allow(unsafe_code)]
    fn drop(&mut self) {
        if let Some(drop_fn) = self.callbacks.drop_ctx_fn
            && !self.callbacks.ctx.is_null()
        {
            // SAFETY: `drop_ctx_fn` is called once when `CallbackIoDriver` is dropped.
            unsafe { drop_fn(self.callbacks.ctx) };
        }
    }
}

impl HostIoDriver for CallbackIoDriver {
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

    fn unregister_object(&self, id: ObjectId) {
        self.paths.write().remove(&id);
    }
}
