// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! FFI error types, status codes, and panic-catching guard.

use std::ffi::{CStr, CString, c_char};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;

/// Status code returned by all `scandal_*` C ABI functions.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScandalStatus {
    /// Operation succeeded.
    Ok = 0,
    /// Invalid argument (e.g. null pointer, invalid UTF-8, out-of-bounds index).
    InvalidArg = 1,
    /// I/O error from local file or host callback.
    Io = 2,
    /// Format or schema error (e.g. corrupt Vortex/Parquet file, missing column).
    Format = 3,
    /// Resource or file not found.
    NotFound = 4,
    /// Internal engine error.
    Internal = 5,
    /// A Rust panic was caught at the FFI boundary.
    Panic = 6,
}

/// Heap-allocated error message returned via out-parameter on failure.
///
/// Callers must free non-null `message` pointers with `scandal_error_free`.
#[repr(C)]
#[derive(Debug)]
pub struct ScandalError {
    pub code: ScandalStatus,
    pub message: *mut c_char,
}

pub(crate) type FfiResult<T> = Result<T, (ScandalStatus, String)>;

#[allow(unsafe_code)]
pub(crate) fn clear_error(out_err: *mut ScandalError) {
    if !out_err.is_null() {
        // SAFETY: Caller guarantees `out_err` is valid for writes when non-null.
        unsafe {
            (*out_err).code = ScandalStatus::Ok;
            (*out_err).message = ptr::null_mut();
        }
    }
}

#[allow(unsafe_code)]
pub(crate) fn write_error(out_err: *mut ScandalError, code: ScandalStatus, msg: &str) {
    if out_err.is_null() {
        return;
    }
    let sanitized = msg.replace('\0', "\\0");
    let c_msg = CString::new(sanitized)
        .map(CString::into_raw)
        .unwrap_or(ptr::null_mut());
    // SAFETY: Caller guarantees `out_err` is valid for writes when non-null.
    unsafe {
        (*out_err).code = code;
        (*out_err).message = c_msg;
    }
}

pub(crate) fn ffi_guard<F>(out_err: *mut ScandalError, f: F) -> ScandalStatus
where
    F: FnOnce() -> FfiResult<()>,
{
    clear_error(out_err);
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(())) => ScandalStatus::Ok,
        Ok(Err((code, msg))) => {
            write_error(out_err, code, &msg);
            code
        }
        Err(payload) => {
            let msg = if let Some(s) = payload.downcast_ref::<&str>() {
                format!("panic across FFI boundary: {s}")
            } else if let Some(s) = payload.downcast_ref::<String>() {
                format!("panic across FFI boundary: {s}")
            } else {
                "unknown panic across FFI boundary".to_owned()
            };
            write_error(out_err, ScandalStatus::Panic, &msg);
            ScandalStatus::Panic
        }
    }
}

pub(crate) fn ffi_void_guard<F>(f: F)
where
    F: FnOnce(),
{
    let _ = catch_unwind(AssertUnwindSafe(f));
}

#[allow(unsafe_code)]
pub(crate) unsafe fn require_ref<'a, T>(ptr: *const T, name: &str) -> FfiResult<&'a T> {
    if ptr.is_null() {
        return Err((
            ScandalStatus::InvalidArg,
            format!("{name} must not be null"),
        ));
    }
    // SAFETY: Caller guarantees `ptr` points to a valid `T` when non-null.
    Ok(unsafe { &*ptr })
}

#[allow(unsafe_code)]
pub(crate) unsafe fn require_mut<'a, T>(ptr: *mut T, name: &str) -> FfiResult<&'a mut T> {
    if ptr.is_null() {
        return Err((
            ScandalStatus::InvalidArg,
            format!("{name} must not be null"),
        ));
    }
    // SAFETY: Caller guarantees `ptr` points to a valid mutable `T` when non-null.
    Ok(unsafe { &mut *ptr })
}

pub(crate) fn require_out<T>(ptr: *mut T, name: &str) -> FfiResult<*mut T> {
    if ptr.is_null() {
        return Err((
            ScandalStatus::InvalidArg,
            format!("{name} must not be null"),
        ));
    }
    Ok(ptr)
}

#[allow(unsafe_code)]
pub(crate) unsafe fn cstr_to_str<'a>(ptr: *const c_char, name: &str) -> FfiResult<&'a str> {
    if ptr.is_null() {
        return Err((
            ScandalStatus::InvalidArg,
            format!("{name} must not be null"),
        ));
    }
    // SAFETY: Caller guarantees `ptr` points to a valid NUL-terminated C string.
    let cstr = unsafe { CStr::from_ptr(ptr) };
    cstr.to_str().map_err(|e| {
        (
            ScandalStatus::InvalidArg,
            format!("{name} is not valid UTF-8: {e}"),
        )
    })
}

/// Frees the error message inside `err` if non-null and resets it to `NULL`.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_error_free(err: *mut ScandalError) {
    ffi_void_guard(|| {
        if err.is_null() {
            return;
        }
        // SAFETY: `err` is non-null and points to a valid `ScandalError`.
        unsafe {
            if !(*err).message.is_null() {
                drop(CString::from_raw((*err).message));
                (*err).message = ptr::null_mut();
            }
            (*err).code = ScandalStatus::Ok;
        }
    });
}
