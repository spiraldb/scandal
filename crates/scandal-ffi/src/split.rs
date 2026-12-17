// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! `TableSplitter` C ABI (`scandal_table_split`, `scandal_splits_len`, `scandal_splits_free`).

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use scandal::{Plan, Split, Splitter, SplitterProgress};

use crate::error::{ScandalError, ScandalStatus, ffi_guard, ffi_void_guard};
use crate::table::ScandalTable;

/// Opaque collection of balanced table splits.
pub struct ScandalSplits {
    pub(crate) root: Arc<Plan>,
    pub(crate) splits: Vec<Split>,
}

/// Computes up to `num_splits` balanced splits for `table` without re-reading footers.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_table_split(
    table: *const ScandalTable,
    num_splits: usize,
    out_splits: *mut *mut ScandalSplits,
    out_err: *mut ScandalError,
) -> ScandalStatus {
    ffi_guard(out_err, || {
        if table.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "table must not be null".to_owned(),
            ));
        }
        if out_splits.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "out_splits must not be null".to_owned(),
            ));
        }
        if num_splits == 0 {
            return Err((
                ScandalStatus::InvalidArg,
                "num_splits must be >= 1".to_owned(),
            ));
        }
        // SAFETY: `table` is non-null and valid.
        let tbl = unsafe { &*table };
        let scheduler = Arc::clone(tbl.runtime.scheduler());
        let mut splitter = Splitter::builder(Arc::clone(&tbl.plan), num_splits)
            .with_scheduler(Arc::clone(&scheduler))
            .start()
            .map_err(|e| {
                (
                    ScandalStatus::Internal,
                    format!("failed to bind splitter: {e}"),
                )
            })?;

        let splits = loop {
            match splitter.step().map_err(|e| {
                (
                    ScandalStatus::Internal,
                    format!("failed to split table: {e}"),
                )
            })? {
                SplitterProgress::Done(splits) => break splits,
                SplitterProgress::Blocked(waiter) => {
                    let completed = tbl
                        .io_driver
                        .drive_sync(&scheduler, 64)
                        .map_err(|e| (ScandalStatus::Io, e.to_string()))?;
                    if completed == 0 && !waiter.has_advanced() {
                        return Err((
                            ScandalStatus::Internal,
                            "splitter stalled with no pending I/O".to_owned(),
                        ));
                    }
                }
            }
        };

        // SAFETY: `out_splits` was checked non-null.
        unsafe {
            *out_splits = Box::into_raw(Box::new(ScandalSplits {
                root: Arc::clone(&tbl.plan),
                splits,
            }))
        };
        Ok(())
    })
}

/// Returns the number of splits in `splits` (or `0` if `splits` is `NULL`).
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_splits_len(splits: *const ScandalSplits) -> usize {
    catch_unwind(AssertUnwindSafe(|| {
        if splits.is_null() {
            return 0;
        }
        // SAFETY: `splits` is non-null and valid.
        unsafe { (*splits).splits.len() }
    }))
    .unwrap_or(0)
}

/// Frees a `ScandalSplits` created by `scandal_table_split`.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_splits_free(splits: *mut ScandalSplits) {
    ffi_void_guard(|| {
        if !splits.is_null() {
            // SAFETY: `splits` was allocated with `Box::into_raw`.
            unsafe { drop(Box::from_raw(splits)) };
        }
    });
}

/// Serializes `splits` as a NUL-terminated JSON UTF-8 `SplitManifest` string.
/// The caller must free `*out_json` with `scandal_splits_json_free`.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_splits_to_json(
    splits: *const ScandalSplits,
    out_json: *mut *mut std::ffi::c_char,
    out_err: *mut ScandalError,
) -> ScandalStatus {
    ffi_guard(out_err, || {
        if splits.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "splits must not be null".to_owned(),
            ));
        }
        if out_json.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "out_json must not be null".to_owned(),
            ));
        }
        // SAFETY: `splits` is non-null and valid.
        let manifest = unsafe { scandal::SplitManifest::from_splits(&(*splits).splits) };
        let json = manifest.to_json_string().map_err(|e| {
            (
                ScandalStatus::Internal,
                format!("failed to serialize splits to JSON: {e}"),
            )
        })?;
        let c_str = std::ffi::CString::new(json).map_err(|e| {
            (
                ScandalStatus::Internal,
                format!("JSON contains interior NUL byte: {e}"),
            )
        })?;
        // SAFETY: `out_json` was checked non-null.
        unsafe { *out_json = c_str.into_raw() };
        Ok(())
    })
}

/// Frees a JSON string created by `scandal_splits_to_json`.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_splits_json_free(json: *mut std::ffi::c_char) {
    ffi_void_guard(|| {
        if !json.is_null() {
            // SAFETY: `json` was allocated with `CString::into_raw`.
            unsafe { drop(std::ffi::CString::from_raw(json)) };
        }
    });
}
