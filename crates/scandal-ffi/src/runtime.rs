// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Opaque `ScandalRuntime` handle and local/callback I/O registration.

use std::ffi::c_char;
use std::path::Path;
use std::sync::Arc;

use scandal::host::HostIoDriver;
use scandal::session::ScanSessionExt;
use scandal::{CoalesceConfig, IoLimits, ObjectSpec};
use scandal_parquet::ParquetSession;
use scandal_tokio::ScanRuntime;
use scandal_tokio::runtime::ObjectLease;
use vortex::VortexSessionDefault;
use vortex_session::VortexSession;

use crate::error::{
    FfiResult, ScandalError, ScandalStatus, cstr_to_str, ffi_guard, ffi_void_guard,
};
use crate::io::{CallbackIoDriver, ScandalIoCallbacks};

/// Default per-object I/O concurrency when the caller passes `max_concurrent_ops = 0`.
const DEFAULT_MAX_CONCURRENT_OPS: usize = 8;

/// Maximum completed I/O requests drained per synchronous `HostIoDriver::drive_sync` poll.
pub(crate) const SYNC_DRIVE_POLL_BATCH: usize = 64;

/// Opaque runtime handle owning `ScanRuntime`, the unified `VortexSession`, and the configured `HostIoDriver`.
pub struct ScandalRuntime {
    pub(crate) inner: Arc<ScanRuntime>,
    pub(crate) callback_driver: Option<Arc<CallbackIoDriver>>,
    pub(crate) max_concurrent_ops: usize,
    pub(crate) session: VortexSession,
}

impl ScandalRuntime {
    fn from_parts(
        inner: Arc<ScanRuntime>,
        callback_driver: Option<Arc<CallbackIoDriver>>,
        max_concurrent_ops: usize,
    ) -> Self {
        let session = VortexSession::default().with_scan_plugins();
        ParquetSession::register(&session);
        Self {
            inner,
            callback_driver,
            max_concurrent_ops,
            session,
        }
    }
    fn validate_limits(
        memory_budget_bytes: u64,
        max_in_flight_bytes: u64,
        max_concurrent_ops: usize,
    ) -> FfiResult<(usize, IoLimits, usize)> {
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
            DEFAULT_MAX_CONCURRENT_OPS
        } else {
            max_concurrent_ops
        };
        Ok((budget, limits, concurrency))
    }

    fn build(
        memory_budget_bytes: u64,
        max_in_flight_bytes: u64,
        max_concurrent_ops: usize,
        callback_driver: Option<Arc<CallbackIoDriver>>,
    ) -> FfiResult<Self> {
        let (budget, limits, concurrency) =
            Self::validate_limits(memory_budget_bytes, max_in_flight_bytes, max_concurrent_ops)?;
        let inner = ScanRuntime::builder()
            .with_memory_budget_bytes(budget)
            .with_io_limits(limits)
            .build();
        Ok(Self::from_parts(inner, callback_driver, concurrency))
    }

    pub(crate) fn io_driver(&self) -> Arc<dyn HostIoDriver> {
        Arc::clone(self.inner.io_router()) as Arc<dyn HostIoDriver>
    }

    pub(crate) fn register_path(&self, path: &str) -> FfiResult<(ObjectLease, u64)> {
        if let Some(cb) = &self.callback_driver {
            let is_local = !path.contains("://") || path.starts_with("file://");
            let coalesce = if is_local {
                scandal::io::CoalesceConfig::nvme()
            } else {
                scandal::io::CoalesceConfig::object_store()
            };
            let spec = ObjectSpec::new(
                scandal::io::ObjectIdentity::named(path),
                self.max_concurrent_ops,
                Some(coalesce),
                None,
            );
            let lease = self
                .inner
                .register_custom_object_leased(spec, Arc::clone(cb) as Arc<dyn HostIoDriver>)
                .map_err(|e| (ScandalStatus::Io, e.to_string()))?;
            let id = lease.id();
            cb.register_path(id, path)?;
            let size = cb.file_size(id)?;
            Ok((lease, size))
        } else {
            let lease = self
                .inner
                .register_local_file_leased(
                    Path::new(path),
                    self.max_concurrent_ops,
                    Some(CoalesceConfig::nvme()),
                )
                .map_err(|e| {
                    let status = if e.kind() == std::io::ErrorKind::NotFound {
                        ScandalStatus::NotFound
                    } else {
                        ScandalStatus::Io
                    };
                    (status, format!("failed to register '{path}': {e}"))
                })?;
            let size = lease
                .byte_len()
                .ok_or_else(|| (ScandalStatus::Io, format!("missing file size for '{path}'")))?;
            Ok((lease, size))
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
        // Validate numeric limits BEFORE wrapping `callbacks` so `drop_ctx_fn` is never invoked
        // on an error return (ownership only transfers to `ScandalRuntime` on `SCANDAL_OK`).
        let (budget, limits, concurrency) = ScandalRuntime::validate_limits(
            memory_budget_bytes,
            max_in_flight_bytes,
            max_concurrent_ops,
        )?;
        let cb_driver = Arc::new(CallbackIoDriver::new(callbacks)?);
        let inner = ScanRuntime::builder()
            .with_memory_budget_bytes(budget)
            .with_io_limits(limits)
            .build();
        let rt = ScandalRuntime::from_parts(inner, Some(cb_driver), concurrency);
        // SAFETY: `out_runtime` was checked non-null.
        unsafe { *out_runtime = Box::into_raw(Box::new(rt)) };
        Ok(())
    })
}

/// Frees a `ScandalRuntime` created by `scandal_runtime_new` or `scandal_runtime_with_io_callbacks`.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_runtime_free(runtime: *mut ScandalRuntime) {
    ffi_void_guard(|| {
        if !runtime.is_null() {
            // SAFETY: `runtime` was allocated with `Box::into_raw`.
            unsafe { drop(Box::from_raw(runtime)) };
        }
    });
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
            return Err((
                ScandalStatus::InvalidArg,
                "runtime must not be null".to_owned(),
            ));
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
