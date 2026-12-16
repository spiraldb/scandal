// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Opaque `ScandalTable` handle and Vortex / Parquet file openers.

use std::ffi::c_char;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use arrow_array::ffi::FFI_ArrowSchema;
use arrow_schema::SchemaRef;
use scandal::format::{FileFormat, ScanHints, ScanRequirements};
use scandal::host::HostIoDriver;
use scandal::io::IoScheduler;
use scandal::operator::scan::ScanRequest;
use scandal::plan::ColumnSelection;
use scandal::{IoContext, Plan};
use scandal_parquet::{ParquetFormat, ParquetSession};
use scandal_tokio::ScanRuntime;
use scandal_tokio::runtime::ObjectLease;
use scandal_vortex::VortexFormat;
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
    object_lease: ObjectLease,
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
                let completed = driver
                    .drive_sync(scheduler, 64)
                    .map_err(|e| (ScandalStatus::Io, e.to_string()))?;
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

impl ScandalTable {
    /// An execution may outlive the table handle. Object identifiers are
    /// meaningful only in the runtime which registered the physical root.
    pub(crate) fn bind(&self, rt: &ScandalRuntime) -> FfiResult<ObjectLease> {
        if !Arc::ptr_eq(&self.runtime, &rt.inner) {
            return Err((
                ScandalStatus::InvalidArg,
                "table belongs to a different runtime".to_owned(),
            ));
        }
        Ok(self.object_lease.clone())
    }

    /// Random probes need a fully addressable physical plan. Scans and splits
    /// perform their own projection-aware discovery on the original metadata.
    pub(crate) fn probe_plan(
        &self,
        projection: ColumnSelection,
        session: &VortexSession,
    ) -> FfiResult<Arc<Plan>> {
        let scheduler = self.runtime.scheduler();
        let scope = scheduler.scope();
        let mut io_session = scope.session();
        let mut io = IoContext::new(&scope, &mut io_session);
        drive_future_sync(scheduler, self.io_driver.as_ref(), async {
            let request = ScanRequest::project_columns(self.plan.dtype(), None, projection)?
                .with_requirements(ScanRequirements {
                    row_address: true,
                    ..ScanRequirements::default()
                })
                .with_hints(ScanHints {
                    random_access: true,
                    ..ScanHints::default()
                })
                .for_expansion(session);
            self.plan.expand_files(&request, &mut io, 1).await
        })
    }
}

/// Retain the opened metadata until the consumer supplies its query.
fn open_impl(rt: &ScandalRuntime, path: &str, format: &dyn FileFormat) -> FfiResult<ScandalTable> {
    let (object_lease, file_size) = rt.register_path(path)?;
    let io_driver = rt.io_driver();
    let scheduler = rt.inner.scheduler();
    let spec = scheduler.object_spec(object_lease.id()).ok_or_else(|| {
        (
            ScandalStatus::Internal,
            format!("'{path}' is not registered"),
        )
    })?;
    let scope = scheduler.scope();
    let mut io_session = scope.session();
    let plan = {
        let mut node_io = IoContext::new(&scope, &mut io_session);
        let node = drive_future_sync(
            scheduler,
            io_driver.as_ref(),
            format.open(&spec, &mut node_io),
        )?;
        Arc::new(Plan::Lazy(node))
    };

    let arrow_schema = vortex_arrow::ArrowSessionExt::arrow(&VortexSession::default())
        .to_arrow_schema(plan.dtype())
        .map_err(|e| {
            (
                ScandalStatus::Format,
                format!("invalid {} schema: {e}", format.name()),
            )
        })?;

    Ok(ScandalTable {
        plan,
        schema: Arc::new(arrow_schema),
        io_driver,
        object_lease,
        _file_size: file_size,
        runtime: Arc::clone(&rt.inner),
    })
}

fn open_vortex_impl(rt: &ScandalRuntime, path: &str) -> FfiResult<ScandalTable> {
    open_impl(rt, path, &VortexFormat::new(VortexSession::default()))
}

fn open_parquet_impl(rt: &ScandalRuntime, path: &str) -> FfiResult<ScandalTable> {
    open_impl(rt, path, &ParquetFormat::new(ParquetSession::new()))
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
