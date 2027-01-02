//! Common boundary for the core, host exporters and format bundles.
//! Every raw pointer follows scandal.h, including pointers nested in descriptors.
//! Borrow inputs for one call. Transfer ownership with [owned] and [take].
use prost::Message;
use std::ffi::{CString, c_char};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr::null_mut;
use vortex_array::dtype::{DType, proto::dtype};
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

pub use crate::batch::scandal_batch;
pub use crate::dynamic::{scandal_dynamic, scandal_join_keys};
pub use crate::format::{scandal_file, scandal_format, scandal_source};
#[cfg(feature = "gather")]
pub use crate::gather::{scandal_gather, scandal_gather_delivery};
pub use crate::load::scandal_load;
pub use crate::merger::scandal_merger;
pub use crate::plan::{PlanHandle as scandal_plan, scandal_estimate};
pub use crate::read::{scandal_buffer, scandal_read};
pub use crate::resources::{scandal_host, scandal_memory, scandal_store};
pub use crate::scan::{scandal_scan, scandal_worker};
pub use crate::session::scandal_buffer_pool;
pub use crate::stats::scandal_stats;
pub use crate::table::{scandal_lookup, scandal_table};
pub use crate::types::*;

pub type scandal_message = Vec<u8>;
pub type scandal_error = CString;
pub type scandal_session = VortexSession;
pub type scandal_formats = scandal::format::Formats;

/// Execute a fallible ABI call. Only failure writes the optional error slot.
///
/// # Safety
/// A non-null error slot must be writable and separate from every input.
pub unsafe fn call<T>(
    err: *mut *mut scandal_error,
    fallback: T,
    f: impl FnOnce() -> VortexResult<T>,
) -> T {
    let result = catch_unwind(AssertUnwindSafe(|| f().map_err(|e| e.to_string())));
    let message = match result {
        Ok(Ok(value)) => return value,
        Ok(Err(message)) => message,
        Err(payload) => {
            let message = payload
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| payload.downcast_ref::<&str>().copied())
                .unwrap_or("unknown payload");
            let diagnostic = format!("panic in ScanDAL: {message}");
            // An arbitrary panic payload can itself panic during destruction.
            if let Err(second) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
                std::mem::forget(second);
            }
            diagnostic
        }
    };
    if !err.is_null() {
        let error = CString::new(message.replace('\0', "\\0")).unwrap_or_default();
        // SAFETY: the caller supplied a separate output slot.
        unsafe { err.write(owned(error)) };
    }
    fallback
}

/// Contain panics in infallible calls, including destructors.
pub fn guard<T: Default>(f: impl FnOnce() -> T) -> T {
    // SAFETY: no error output requested.
    unsafe { call(null_mut(), T::default(), || Ok(f())) }
}

pub fn owned<T>(value: T) -> *mut T {
    Box::into_raw(Box::new(value))
}

/// # Safety
/// The pointer must be a live, exclusively owned result of [owned] returned once.
pub unsafe fn take<T>(p: *mut T) -> T {
    // SAFETY: ownership transfers back to Rust.
    unsafe { *Box::from_raw(p) }
}

/// # Safety
/// The caller lends a live handle for the returned borrow.
pub unsafe fn get<'a, T>(p: *const T) -> &'a T {
    // SAFETY: shared borrow under the handle contract.
    unsafe { &*p }
}

/// # Safety
/// The caller lends an exclusive handle for the returned borrow.
pub unsafe fn get_mut<'a, T>(p: *mut T) -> &'a mut T {
    // SAFETY: exclusive borrow under the handle contract.
    unsafe { &mut *p }
}

/// # Safety
/// Nonempty inputs must remain readable and aligned for the borrow.
pub unsafe fn slice<'a, T>(p: *const T, len: usize) -> &'a [T] {
    if len == 0 {
        return &[];
    }
    // SAFETY: caller provides len initialized elements.
    unsafe { std::slice::from_raw_parts(p, len) }
}

impl From<&[u8]> for scandal_bytes {
    fn from(s: &[u8]) -> Self {
        Self {
            data: s.as_ptr(),
            len: s.len(),
        }
    }
}
impl From<&str> for scandal_bytes {
    fn from(s: &str) -> Self {
        s.as_bytes().into()
    }
}
impl scandal_bytes {
    /// # Safety
    /// The bytes must remain readable for the returned borrow.
    pub unsafe fn as_slice<'a>(self) -> &'a [u8] {
        // SAFETY: forwarded slice contract.
        unsafe { slice(self.data, self.len) }
    }
    /// # Safety
    /// The bytes must remain readable for the returned borrow.
    pub unsafe fn text<'a>(self) -> VortexResult<&'a str> {
        // SAFETY: forwarded byte lifetime.
        std::str::from_utf8(unsafe { self.as_slice() })
            .map_err(|e| vortex_err!("invalid UTF-8: {e}"))
    }
    /// # Safety
    /// The descriptor must be readable until decoding finishes.
    pub unsafe fn dtype(self, session: &VortexSession) -> VortexResult<DType> {
        // SAFETY: the decoder only borrows input during this call.
        let proto = dtype::DType::decode(unsafe { self.as_slice() })
            .map_err(|e| vortex_err!("invalid type: {e}"))?;
        DType::from_proto(&proto, session)
    }
}
pub fn encode_dtype(dtype: &DType) -> VortexResult<Vec<u8>> {
    Ok(dtype::DType::try_from(dtype)?.encode_to_vec())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_error_message(e: *const scandal_error) -> *const c_char {
    // SAFETY: borrowed until the caller frees the error.
    guard(|| unsafe { get(e) }.as_ptr())
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_message_bytes(m: *const scandal_message) -> scandal_bytes {
    // SAFETY: borrowed until the caller frees the message.
    guard(|| unsafe { get(m) }.as_slice().into())
}
