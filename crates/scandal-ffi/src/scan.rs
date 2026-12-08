// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! `Scan` -> Arrow C Data Interface (`FFI_ArrowArrayStream`) bridge.

use std::ffi::c_char;
use std::sync::Arc;

use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, Field, Schema, SchemaRef};
use scandal::compile::Blueprint;
use scandal::host::SyncPullScanner;
use scandal::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::{ColMask, FieldId, OrderMode, Plan, Scan};

use crate::error::{FfiResult, ScandalError, ScandalStatus, cstr_to_str, ffi_guard};
use crate::runtime::ScandalRuntime;
use crate::split::ScandalSplits;
use crate::table::ScandalTable;

struct ScandalStreamReader {
    scanner: SyncPullScanner,
    schema: SchemaRef,
}

impl Iterator for ScandalStreamReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.scanner.next_batch() {
            Ok(Some(batch)) => Some(Ok(batch)),
            Ok(None) => None,
            Err(e) => Some(Err(ArrowError::ExternalError(Box::new(e)))),
        }
    }
}

impl RecordBatchReader for ScandalStreamReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe fn parse_projection(
    table_schema: &Schema,
    projected_cols: *const *const c_char,
    num_cols: usize,
) -> FfiResult<(Option<ColMask>, SchemaRef)> {
    if num_cols == 0 || projected_cols.is_null() {
        return Ok((None, Arc::new(table_schema.clone())));
    }
    // SAFETY: Caller guarantees `projected_cols` points to `num_cols` C-string pointers.
    let col_ptrs = unsafe { std::slice::from_raw_parts(projected_cols, num_cols) };
    let mut fields: Vec<Field> = Vec::with_capacity(num_cols);
    let mut field_ids: Vec<FieldId> = Vec::with_capacity(num_cols);
    for (idx, &ptr) in col_ptrs.iter().enumerate() {
        // SAFETY: Each pointer is validated in `cstr_to_str`.
        let name = unsafe { cstr_to_str(ptr, &format!("projected_cols[{idx}]"))? };
        let (col_idx, field) = table_schema.column_with_name(name).ok_or_else(|| {
            (
                ScandalStatus::Format,
                format!("column '{name}' not found in table schema"),
            )
        })?;
        let fid = FieldId(col_idx);
        field_ids.push(fid);
        fields.push(field.clone());
    }
    let mask = ColMask::from_indices(field_ids);
    let projected_schema = Arc::new(Schema::new_with_metadata(
        fields,
        table_schema.metadata().clone(),
    ));
    Ok((Some(mask), projected_schema))
}

fn open_scan_stream(
    rt: &ScandalRuntime,
    tbl: &ScandalTable,
    plan: Arc<Plan>,
    projected_cols: *const *const c_char,
    num_cols: usize,
    limit: i64,
    out_stream: *mut FFI_ArrowArrayStream,
) -> FfiResult<()> {
    if out_stream.is_null() {
        return Err((
            ScandalStatus::InvalidArg,
            "out_stream must not be null".to_owned(),
        ));
    }
    // SAFETY: `projected_cols` and `num_cols` are validated inside `parse_projection`.
    let (col_mask, projected_schema) =
        unsafe { parse_projection(tbl.schema.as_ref(), projected_cols, num_cols)? };

    let blueprint = Arc::new(
        Blueprint::compile(plan.dtype(), None, col_mask.unwrap_or_else(ColMask::all))
            .map_err(|e| {
                (
                    ScandalStatus::Internal,
                    format!("failed to compile scan blueprint: {e}"),
                )
            })?,
    );
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("scandal-ffi-scan"),
        0,
        None,
        Some(tbl._file_size),
    ));
    let mut scan = Scan::open_with_scheduler(plan, blueprint, scheduler, OrderMode::Unordered);
    if limit >= 0 {
        let lim = u64::try_from(limit).unwrap_or(u64::MAX);
        scan = scan.with_row_limit(lim);
    }
    let scan = Arc::new(scan);
    let scanner =
        SyncPullScanner::new(scan, 1, rt.io_driver()).with_schema(Arc::clone(&projected_schema));
    let reader = ScandalStreamReader {
        scanner,
        schema: projected_schema,
    };
    let ffi_stream = FFI_ArrowArrayStream::new(Box::new(reader));
    // SAFETY: `out_stream` was checked non-null and is valid for writes.
    unsafe { std::ptr::write(out_stream, ffi_stream) };
    Ok(())
}

/// Opens a full-table scan and populates `out_stream` with an `FFI_ArrowArrayStream`.
///
/// Pass `projected_cols = NULL` or `num_cols = 0` to scan all columns.
/// Pass `limit < 0` for no row limit.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_scan_open(
    runtime: *mut ScandalRuntime,
    table: *const ScandalTable,
    projected_cols: *const *const c_char,
    num_cols: usize,
    limit: i64,
    out_stream: *mut FFI_ArrowArrayStream,
    out_err: *mut ScandalError,
) -> ScandalStatus {
    ffi_guard(out_err, || {
        if runtime.is_null() {
            return Err((ScandalStatus::InvalidArg, "runtime must not be null".to_owned()));
        }
        if table.is_null() {
            return Err((ScandalStatus::InvalidArg, "table must not be null".to_owned()));
        }
        // SAFETY: `runtime` and `table` are non-null and valid.
        let rt = unsafe { &*runtime };
        // SAFETY: `table` is non-null and valid.
        let tbl = unsafe { &*table };
        open_scan_stream(
            rt,
            tbl,
            Arc::clone(&tbl.plan),
            projected_cols,
            num_cols,
            limit,
            out_stream,
        )
    })
}

/// Opens a scan over a single split from `splits` and populates `out_stream`.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_scan_open_split(
    runtime: *mut ScandalRuntime,
    table: *const ScandalTable,
    splits: *const ScandalSplits,
    split_idx: usize,
    projected_cols: *const *const c_char,
    num_cols: usize,
    limit: i64,
    out_stream: *mut FFI_ArrowArrayStream,
    out_err: *mut ScandalError,
) -> ScandalStatus {
    ffi_guard(out_err, || {
        if runtime.is_null() {
            return Err((ScandalStatus::InvalidArg, "runtime must not be null".to_owned()));
        }
        if table.is_null() {
            return Err((ScandalStatus::InvalidArg, "table must not be null".to_owned()));
        }
        if splits.is_null() {
            return Err((ScandalStatus::InvalidArg, "splits must not be null".to_owned()));
        }
        // SAFETY: `runtime`, `table`, and `splits` are non-null and valid.
        let rt = unsafe { &*runtime };
        // SAFETY: `table` is non-null and valid.
        let tbl = unsafe { &*table };
        // SAFETY: `splits` is non-null and valid.
        let sp = unsafe { &*splits };
        let split = sp.splits.get(split_idx).ok_or_else(|| {
            (
                ScandalStatus::InvalidArg,
                format!("split_idx {split_idx} out of bounds (len {})", sp.splits.len()),
            )
        })?;
        open_scan_stream(
            rt,
            tbl,
            Arc::clone(&split.plan),
            projected_cols,
            num_cols,
            limit,
            out_stream,
        )
    })
}
