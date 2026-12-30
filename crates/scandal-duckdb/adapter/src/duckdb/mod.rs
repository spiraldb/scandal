// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

mod aggregate_pushdown;
mod bind_input;
mod connection;
mod data;
mod data_chunk;
mod database;
mod ddb_string;
mod expr;
mod function;
mod logical_type;
mod macro_;
mod query_result;
mod reusable_dict;
mod selection_vector;
mod string_map;
mod table_filter;
mod table_init_input;
mod value;
mod vector;
mod vector_buffer;

use crate::cpp;
use crate::native_io::panic_message;
use std::error::Error;
use std::ffi::CStr;
use std::ffi::c_void;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;

pub use aggregate_pushdown::*;
pub use bind_input::*;
pub use connection::*;
pub use data::*;
pub use data_chunk::*;
pub use database::*;
pub use ddb_string::*;
pub use expr::*;
pub use function::*;
pub use logical_type::*;
pub use query_result::*;
pub use reusable_dict::*;
pub use selection_vector::*;
pub use string_map::*;
pub use table_filter::*;
pub use table_init_input::*;
pub use value::*;
pub use vector::*;
pub use vector_buffer::*;
use vortex::error::VortexError;
use vortex::error::VortexResult;

// The worker that reports an error may differ from the one that raised it.
#[derive(Clone, Debug)]
struct DuckError {
    kind: u8,
    message: String,
}

impl fmt::Display for DuckError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl Error for DuckError {}

impl DuckError {
    fn from_scan(error: VortexError) -> Self {
        let mut source = error.source();
        while let Some(err) = source {
            if let Some(duck) = err.downcast_ref::<Self>() {
                return duck.clone();
            }
            source = err.source();
        }
        Self {
            kind: 0,
            message: error.to_string(),
        }
    }
}

/// Converts a `duckdb_vx_error` out-parameter into a [`VortexResult`], freeing the error if set.
///
/// # Safety
///
/// `err` must be either null or a valid, unfreed `duckdb_vx_error` handle returned by the C++ FFI
/// layer. This function takes ownership of `err` and frees it when non-null; callers must not use
/// `err` again after calling this function.
pub(crate) unsafe fn check_vx_error(err: cpp::duckdb_vx_error) -> VortexResult<()> {
    if err.is_null() {
        return Ok(());
    }
    let msg = unsafe { CStr::from_ptr(cpp::duckdb_vx_error_value(err)) }
        .to_string_lossy()
        .into_owned();
    let kind = unsafe { cpp::duckdb_vx_error_type(err) };
    unsafe { cpp::duckdb_vx_error_free(err) };
    if kind == 0 {
        return Err(VortexError::new(msg));
    }
    Err(VortexError::external(DuckError { kind, message: msg }))
}

/// Try to execute a Rust function, or else return a null pointer and set the error.
pub fn try_or_null<T>(
    error_out: &mut cpp::duckdb_vx_error,
    function: impl FnOnce() -> VortexResult<*mut T>,
) -> *mut T {
    try_or_else(error_out, ptr::null_mut(), function)
}

/// Return a default value when the callback sets a DuckDB error.
pub fn try_or<T: Default>(
    error_out: &mut cpp::duckdb_vx_error,
    function: impl FnOnce() -> VortexResult<T>,
) -> T {
    try_or_else(error_out, T::default(), function)
}

/// DuckDB aborts on foreign exceptions. A failed callback terminates the
/// query, so DuckDB will discard its potentially incomplete execution state.
pub(crate) fn try_or_else<T>(
    error_out: &mut cpp::duckdb_vx_error,
    fallback: T,
    function: impl FnOnce() -> VortexResult<T>,
) -> T {
    let result = catch_unwind(AssertUnwindSafe(|| {
        function().map_err(DuckError::from_scan)
    }))
    .unwrap_or_else(|panic| {
        Err(DuckError {
            kind: 0,
            message: format!("ScanDAL callback panicked: {}", panic_message(&*panic)),
        })
    });
    match result {
        Ok(value) => {
            *error_out = ptr::null_mut();
            value
        }
        Err(DuckError { kind, message }) => {
            *error_out = unsafe {
                cpp::duckdb_vx_error_create(message.as_ptr().cast(), message.len(), kind)
            };
            fallback
        }
    }
}

/// Creates a function that drops a `Box<T>` when called.
extern "C-unwind" fn drop_boxed<T>(ptr: *mut c_void) {
    // Safety: We assume that the pointer is valid and points to a Box<T>.
    // The caller is responsible for ensuring that the pointer is valid.
    if !ptr.is_null() {
        // A plugin destructor has no query error channel.
        let value = unsafe { Box::from_raw(ptr.cast::<T>()) };
        drop(catch_unwind(AssertUnwindSafe(|| drop(value))));
    }
}
