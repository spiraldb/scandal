// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Opaque `ScandalRuntime` handle and local/callback I/O registration.

use std::ffi::c_char;
use std::path::Path;
use std::sync::Arc;

use scandal::host::{HostIoDriver, LocalFileDriver};
use scandal::{IoLimits, ObjectId, ObjectIdentity, ObjectSpec, ScanRuntime};

use crate::error::{FfiResult, ScandalError, ScandalStatus, cstr_to_str, ffi_guard};
use crate::io::{CallbackIoDriver, ScandalIoCallbacks};

/// Opaque runtime handle owning `ScanRuntime` and the configured `HostIoDriver`.
pub struct ScandalRuntime {
    pub(crate) inner: Arc<ScanRuntime>,
    pub(crate) local_driver: Arc<LocalFileDriver>,
    pub(crate) callback_driver: Option<Arc<CallbackIoDriver>>,
    pub(crate) max_concurrent_ops: usize,
}

impl ScandalRuntime {
    fn build(
        memory_budget_bytes: u64,
        max_in_flight_bytes: u64,
        max_concurrent_ops: usize,
        callback_driver: Option<Arc<CallbackIoDriver>>,
    ) -> FfiResult<Self> {
        let budget = usize::try_from(memory_budget_bytes).map_err(|_| {
            (
                ScandalStatus::InvalidArg,
                format!("memory_budget_bytes {memory_budget_bytes} overflows usize"),
            )
        })?;
        let mut limits = IoLimits::default();
        if max_in_flight_bytes > 0 {
            limits.in_flight_bytes = usize::try_from(max_in_flight_bytes).map_err(|_| {
                (
                    ScandalStatus::InvalidArg,
                    format!("max_in_flight_bytes {max_in_flight_bytes} overflows usize"),
                )
            })?;
        }
        let concurrency = if max_concurrent_ops == 0 {
            8
        } else {
            max_concurrent_ops
        };
        let inner = ScanRuntime::builder()
            .with_memory_budget_bytes(budget)
            .with_io_limits(limits)
            .build();
        Ok(Self {
            inner,
            local_driver: Arc::new(LocalFileDriver::new()),
            callback_driver,
            max_concurrent_ops: concurrency,
        })
    }

    pub(crate) fn io_driver(&self) -> Arc<dyn HostIoDriver> {
        if let Some(cb) = &self.callback_driver {
            Arc::clone(cb) as Arc<dyn HostIoDriver>
        } else {
            Arc::clone(&self.local_driver) as Arc<dyn HostIoDriver>
        }
    }

    pub(crate) fn register_path(&self, path: &str) -> FfiResult<(ObjectId, u64)> {
        if let Some(cb) = &self.callback_driver {
            let id = self.inner.register_custom_object(
                ObjectSpec::new(
                    ObjectIdentity::named(path),
                    self.max_concurrent_ops,
                    None,
                    None,
                ),
                Arc::clone(cb) as Arc<dyn HostIoDriver>,
            );
            cb.register_path(id, path)?;
            let size = cb.file_size(id)?;
            Ok((id, size))
        } else {
            let (id, size) = self
                .inner
                .register_local_file(Path::new(path), self.max_concurrent_ops, None)
                .map_err(|e| {
                    let status = if e.kind() == std::io::ErrorKind::NotFound {
                        ScandalStatus::NotFound
                    } else {
                        ScandalStatus::Io
                    };
                    (status, format!("failed to register '{path}': {e}"))
                })?;
            let _ = self.local_driver.register_file(id, path);
            Ok((id, size))
        }
    }
}

/// Creates a new `ScandalRuntime` using the built-in `LocalFileDriver`.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_runtime_new(
    memory_budget_bytes: u64,
    max_in_flight_bytes: u64,
    max_concurrent_ops: usize,
    out_runtime: *mut *mut ScandalRuntime,
    out_err: *mut ScandalError,
) -> ScandalStatus {
    ffi_guard(out_err, || {
        if out_runtime.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "out_runtime must not be null".to_owned(),
            ));
        }
        let rt = ScandalRuntime::build(
            memory_budget_bytes,
            max_in_flight_bytes,
            max_concurrent_ops,
            None,
        )?;
        // SAFETY: `out_runtime` was checked non-null.
        unsafe { *out_runtime = Box::into_raw(Box::new(rt)) };
        Ok(())
    })
}

/// Creates a new `ScandalRuntime` using custom C I/O callbacks.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_runtime_with_io_callbacks(
    memory_budget_bytes: u64,
    max_in_flight_bytes: u64,
    max_concurrent_ops: usize,
    callbacks: ScandalIoCallbacks,
    out_runtime: *mut *mut ScandalRuntime,
    out_err: *mut ScandalError,
) -> ScandalStatus {
    ffi_guard(out_err, || {
        if out_runtime.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "out_runtime must not be null".to_owned(),
            ));
        }
        let cb_driver = Arc::new(CallbackIoDriver::new(callbacks)?);
        let rt = ScandalRuntime::build(
            memory_budget_bytes,
            max_in_flight_bytes,
            max_concurrent_ops,
            Some(cb_driver),
        )?;
        // SAFETY: `out_runtime` was checked non-null.
        unsafe { *out_runtime = Box::into_raw(Box::new(rt)) };
        Ok(())
    })
}

/// Frees a `ScandalRuntime` created by `scandal_runtime_new` or `scandal_runtime_with_io_callbacks`.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_runtime_free(runtime: *mut ScandalRuntime) {
    if !runtime.is_null() {
        // SAFETY: `runtime` was allocated with `Box::into_raw`.
        unsafe { drop(Box::from_raw(runtime)) };
    }
}

/// Registers a local file path with the runtime's `LocalFileDriver` and returns its `ObjectId`.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_register_local_file(
    runtime: *mut ScandalRuntime,
    path: *const c_char,
    out_object_id: *mut u64,
    out_err: *mut ScandalError,
) -> ScandalStatus {
    ffi_guard(out_err, || {
        if runtime.is_null() {
            return Err((ScandalStatus::InvalidArg, "runtime must not be null".to_owned()));
        }
        if out_object_id.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "out_object_id must not be null".to_owned(),
            ));
        }
        // SAFETY: `runtime` is non-null and valid.
        let rt = unsafe { &*runtime };
        // SAFETY: `path` is validated in `cstr_to_str`.
        let path_str = unsafe { cstr_to_str(path, "path")? };
        let (id, _) = rt
            .inner
            .register_local_file(Path::new(path_str), rt.max_concurrent_ops, None)
            .map_err(|e| {
                let status = if e.kind() == std::io::ErrorKind::NotFound {
                    ScandalStatus::NotFound
                } else {
                    ScandalStatus::Io
                };
                (status, format!("failed to register '{path_str}': {e}"))
            })?;
        // SAFETY: `out_object_id` was checked non-null.
        unsafe { *out_object_id = u64::from(id.0) };
        Ok(())
    })
}
