// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Opaque `ScandalTable` handle and Vortex / Parquet file openers.

use std::ffi::c_char;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use arrow_array::ffi::FFI_ArrowSchema;
use arrow_schema::SchemaRef;
use parquet::file::metadata::ParquetMetaDataReader;
use scandal::host::HostIoDriver;
use scandal::io::{
    ByteRead, IoScheduler, MemoryPlacement, ObjectId, ObjectIdentity, PhysicalRead, PhysicalReadId,
    Priority,
};
use scandal::{IoCx, Plan};
use scandal_parquet::{ParquetPlanBuilder, ParquetSession};
use scandal_tokio::ScanRuntime;
use scandal_tokio::runtime::ObjectLease;
use scandal_vortex::{VortexPlanBuilder, open_footer_sans_io};
use vortex::VortexSessionDefault;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use crate::error::{
    FfiResult, ScandalError, ScandalStatus, cstr_to_str, ffi_guard, ffi_void_guard,
};
use crate::runtime::ScandalRuntime;

/// Opaque opened table handle (Vortex or Parquet) ready for splitting, scanning, or probing.
pub struct ScandalTable {
    pub(crate) plan: Arc<Plan>,
    pub(crate) schema: SchemaRef,
    pub(crate) io_driver: Arc<dyn HostIoDriver>,
    pub(crate) _object_lease: ObjectLease,
    pub(crate) _file_size: u64,
    pub(crate) runtime: Arc<ScanRuntime>,
}

fn drive_future_sync<F, T>(
    scheduler: &IoScheduler,
    driver: &dyn HostIoDriver,
    fut: F,
) -> FfiResult<T>
where
    F: std::future::Future<Output = VortexResult<T>>,
{
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut pinned = pin!(fut);
    loop {
        match pinned.as_mut().poll(&mut cx) {
            Poll::Ready(Ok(val)) => return Ok(val),
            Poll::Ready(Err(e)) => {
                return Err((ScandalStatus::Format, format!("failed to open file: {e}")));
            }
            Poll::Pending => {
                let completed = driver.drive_sync(scheduler, 64);
                if completed == 0 {
                    return Err((
                        ScandalStatus::Internal,
                        "sans-IO open stalled with no pending I/O".to_owned(),
                    ));
                }
            }
        }
    }
}

fn read_sync_range(
    driver: &dyn HostIoDriver,
    object_id: ObjectId,
    start: u64,
    end: u64,
) -> FfiResult<vortex_buffer::ByteBuffer> {
    let len_u32 = u32::try_from(end.saturating_sub(start)).map_err(|_| {
        (
            ScandalStatus::InvalidArg,
            "sync read range exceeds u32::MAX".to_owned(),
        )
    })?;
    let pr = PhysicalRead {
        id: PhysicalReadId::pack(object_id, 1),
        object: object_id,
        identity: ObjectIdentity::unique("scandal-ffi"),
        read: ByteRead::range(start, len_u32),
        priority: Priority::Demand,
        placement: MemoryPlacement::default(),
    };
    let res = driver.execute_read_sync(pr).ok_or_else(|| {
        (
            ScandalStatus::Internal,
            "IoDriver does not support synchronous reads".to_owned(),
        )
    })?;
    let read_res = res.map_err(|e| (ScandalStatus::Io, format!("I/O read failed: {e}")))?;
    Ok(read_res.bytes.to_host_sync())
}

fn open_vortex_impl(rt: &ScandalRuntime, path: &str) -> FfiResult<ScandalTable> {
    let (object_lease, file_size) = rt.register_path(path)?;
    let object_id = object_lease.id();
    let io_driver = rt.io_driver();
    let session = VortexSession::default();
    let scheduler = rt.inner.scheduler();
    let scope = scheduler.scope();
    let mut io_session = scheduler.session(&scope);

    let footer = {
        let mut io_cx = IoCx::new(scheduler, &mut io_session, None);
        let fut = open_footer_sans_io(object_id, Some(file_size), None, &session, &mut io_cx);
        let (footer, _) = drive_future_sync(scheduler, io_driver.as_ref(), fut)?;
        footer
    };

    let arrow_schema = vortex_arrow::ArrowSessionExt::arrow(&session)
        .to_arrow_schema(footer.dtype())
        .map_err(|e| (ScandalStatus::Format, format!("invalid Vortex schema: {e}")))?;
    let schema = Arc::new(arrow_schema);

    let plan = VortexPlanBuilder::new(session, object_id)
        .build_footer(&footer)
        .map_err(|e| {
            (
                ScandalStatus::Format,
                format!("failed to build Vortex plan: {e}"),
            )
        })?;

    Ok(ScandalTable {
        plan,
        schema,
        io_driver,
        _object_lease: object_lease,
        _file_size: file_size,
        runtime: Arc::clone(&rt.inner),
    })
}

fn open_parquet_impl(rt: &ScandalRuntime, path: &str) -> FfiResult<ScandalTable> {
    let (object_lease, file_size) = rt.register_path(path)?;
    let object_id = object_lease.id();
    if file_size < 8 {
        return Err((
            ScandalStatus::Format,
            format!("Parquet file '{path}' is too small ({file_size} bytes)"),
        ));
    }
    let io_driver = rt.io_driver();

    // Read 8-byte Parquet footer suffix: [4-byte metadata_len LE][4-byte "PAR1"].
    let tail = read_sync_range(io_driver.as_ref(), object_id, file_size - 8, file_size)?;
    let tail_bytes = tail.as_ref();
    if tail_bytes.len() != 8 {
        return Err((
            ScandalStatus::Io,
            format!(
                "short read on Parquet trailer for '{path}': expected 8 bytes, got {}",
                tail_bytes.len()
            ),
        ));
    }
    if &tail_bytes[4..8] != b"PAR1" {
        return Err((
            ScandalStatus::Format,
            format!("'{path}' is not a valid Parquet file (missing PAR1 magic)"),
        ));
    }
    let meta_len = u64::from(u32::from_le_bytes([
        tail_bytes[0],
        tail_bytes[1],
        tail_bytes[2],
        tail_bytes[3],
    ]));
    if meta_len + 8 > file_size {
        return Err((
            ScandalStatus::Format,
            format!("Parquet metadata length {meta_len} exceeds file size {file_size}"),
        ));
    }
    let meta_start = file_size - 8 - meta_len;
    let meta_buf = read_sync_range(io_driver.as_ref(), object_id, meta_start, file_size - 8)?;
    let metadata = ParquetMetaDataReader::decode_metadata(meta_buf.as_ref()).map_err(|e| {
        (
            ScandalStatus::Format,
            format!("invalid Parquet metadata: {e}"),
        )
    })?;
    let metadata = Arc::new(metadata);

    let session = ParquetSession::new();
    let plan = ParquetPlanBuilder::new(session, object_id)
        .build(metadata)
        .map_err(|e| {
            (
                ScandalStatus::Format,
                format!("failed to build Parquet plan: {e}"),
            )
        })?;

    let vx_session = VortexSession::default();
    let arrow_schema = vortex_arrow::ArrowSessionExt::arrow(&vx_session)
        .to_arrow_schema(plan.dtype())
        .map_err(|e| {
            (
                ScandalStatus::Format,
                format!("invalid Parquet schema: {e}"),
            )
        })?;
    let schema = Arc::new(arrow_schema);

    Ok(ScandalTable {
        plan,
        schema,
        io_driver,
        _object_lease: object_lease,
        _file_size: file_size,
        runtime: Arc::clone(&rt.inner),
    })
}

/// Opens a Vortex file and returns an opaque `ScandalTable*`.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_open_vortex_file(
    runtime: *mut ScandalRuntime,
    path: *const c_char,
    out_table: *mut *mut ScandalTable,
    out_err: *mut ScandalError,
) -> ScandalStatus {
    ffi_guard(out_err, || {
        if runtime.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "runtime must not be null".to_owned(),
            ));
        }
        if out_table.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "out_table must not be null".to_owned(),
            ));
        }
        // SAFETY: `runtime` is non-null and valid.
        let rt = unsafe { &*runtime };
        // SAFETY: `path` is validated in `cstr_to_str`.
        let path_str = unsafe { cstr_to_str(path, "path")? };
        let table = open_vortex_impl(rt, path_str)?;
        // SAFETY: `out_table` was checked non-null.
        unsafe { *out_table = Box::into_raw(Box::new(table)) };
        Ok(())
    })
}

/// Opens a Parquet file and returns an opaque `ScandalTable*`.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_open_parquet_file(
    runtime: *mut ScandalRuntime,
    path: *const c_char,
    out_table: *mut *mut ScandalTable,
    out_err: *mut ScandalError,
) -> ScandalStatus {
    ffi_guard(out_err, || {
        if runtime.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "runtime must not be null".to_owned(),
            ));
        }
        if out_table.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "out_table must not be null".to_owned(),
            ));
        }
        // SAFETY: `runtime` is non-null and valid.
        let rt = unsafe { &*runtime };
        // SAFETY: `path` is validated in `cstr_to_str`.
        let path_str = unsafe { cstr_to_str(path, "path")? };
        let table = open_parquet_impl(rt, path_str)?;
        // SAFETY: `out_table` was checked non-null.
        unsafe { *out_table = Box::into_raw(Box::new(table)) };
        Ok(())
    })
}

/// Exports the table's Arrow schema into a caller-provided `FFI_ArrowSchema`.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_table_schema(
    table: *const ScandalTable,
    out_schema: *mut FFI_ArrowSchema,
    out_err: *mut ScandalError,
) -> ScandalStatus {
    ffi_guard(out_err, || {
        if table.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "table must not be null".to_owned(),
            ));
        }
        if out_schema.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "out_schema must not be null".to_owned(),
            ));
        }
        // SAFETY: `table` is non-null and valid.
        let tbl = unsafe { &*table };
        let ffi_schema = FFI_ArrowSchema::try_from(tbl.schema.as_ref()).map_err(|e| {
            (
                ScandalStatus::Internal,
                format!("failed to export Arrow schema: {e}"),
            )
        })?;
        // SAFETY: `out_schema` was checked non-null and is valid for writes.
        unsafe { std::ptr::write(out_schema, ffi_schema) };
        Ok(())
    })
}

/// Frees a `ScandalTable` created by `scandal_open_vortex_file` or `scandal_open_parquet_file`.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_table_free(table: *mut ScandalTable) {
    ffi_void_guard(|| {
        if !table.is_null() {
            // SAFETY: `table` was allocated with `Box::into_raw`.
            unsafe { drop(Box::from_raw(table)) };
        }
    });
}
