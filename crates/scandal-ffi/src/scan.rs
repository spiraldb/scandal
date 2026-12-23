// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! `Scan` -> Arrow C Data Interface (`FFI_ArrowArrayStream`) bridge.

use std::ffi::c_char;
use std::sync::Arc;

use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, Schema, SchemaRef};
use scandal::Plan;
use scandal::host::SyncArrayScanner;
use scandal::operator::scan::{ScanOrder, ScanRequest};
use scandal_tokio::arrow_export::{ArrowBatchExport, ArrowProjection};
use scandal_tokio::runtime::ObjectLease;
use vortex_array::ExecutionCtx;
use vortex_arrow::{ArrowExportOptions, CompactBuffers};

use crate::error::{
    FfiResult, ScandalError, ScandalStatus, cstr_to_str, ffi_guard, require_out, require_ref,
};
use crate::runtime::ScandalRuntime;
use crate::split::ScandalSplits;
use crate::table::ScandalTable;

/// Row-order guarantee requested for a scan.
#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScandalScanOrder {
    /// Emit rows in arbitrary order for maximum throughput (default).
    Unordered = 0,
    /// Preserve the table's increasing physical row order (`0 .. N-1`).
    RowOrdered = 1,
    /// Emit rows in reverse physical row order (`N-1 .. 0`).
    ReverseRowOrdered = 2,
}

impl TryFrom<u32> for ScandalScanOrder {
    type Error = (ScandalStatus, String);

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Unordered),
            1 => Ok(Self::RowOrdered),
            2 => Ok(Self::ReverseRowOrdered),
            other => Err((
                ScandalStatus::InvalidArg,
                format!("invalid ScandalScanOrder value: {other}"),
            )),
        }
    }
}

impl From<ScandalScanOrder> for ScanOrder {
    fn from(order: ScandalScanOrder) -> Self {
        match order {
            ScandalScanOrder::Unordered => Self::Unordered,
            ScandalScanOrder::RowOrdered => Self::RowOrdered,
            ScandalScanOrder::ReverseRowOrdered => Self::ReverseRowOrdered,
        }
    }
}

/// Optional scan configuration passed to `scandal_scan_open_with_options` and
/// `scandal_scan_open_split_with_options`.
///
/// `order` is stored as a fixed-width `u32` (not a Rust `enum`) so reading from raw C
/// pointers is always defined behavior; invalid discriminants return `SCANDAL_INVALID_ARG`.
///
/// Prefer [`scandal_scan_options_default`] over zero-initialization, since `limit = 0`
/// means "emit 0 rows" while `limit = -1` means "no row limit".
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct ScandalScanOptions {
    pub order: u32,
    pub limit: i64,
    pub num_workers: usize,
}

impl Default for ScandalScanOptions {
    fn default() -> Self {
        Self {
            order: ScandalScanOrder::Unordered as u32,
            limit: -1,
            num_workers: 0,
        }
    }
}

/// Returns default [`ScandalScanOptions`] (`order = SCANDAL_SCAN_UNORDERED`,
/// `limit = -1`, `num_workers = 0`).
#[unsafe(no_mangle)]
pub extern "C" fn scandal_scan_options_default() -> ScandalScanOptions {
    ScandalScanOptions::default()
}

struct ScandalStreamReader {
    scanner: SyncArrayScanner,
    exporter: ArrowBatchExport,
    _route: ObjectLease,
    exec_ctx: ExecutionCtx,
    export_opts: ArrowExportOptions,
}

impl Iterator for ScandalStreamReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.scanner.next_array() {
            Ok(Some(arr)) => Some(
                self.exporter
                    .export(arr, &self.export_opts, &mut self.exec_ctx)
                    .map_err(|e| ArrowError::ExternalError(Box::new(e))),
            ),
            Ok(None) => None,
            Err(e) => Some(Err(ArrowError::ExternalError(Box::new(e)))),
        }
    }
}

impl RecordBatchReader for ScandalStreamReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(self.exporter.schema())
    }
}

#[allow(unsafe_code)]
pub(crate) unsafe fn parse_projection(
    table_schema: &Schema,
    projected_cols: *const *const c_char,
    num_cols: usize,
) -> FfiResult<ArrowProjection> {
    if num_cols == 0 {
        return Ok(ArrowProjection::full(table_schema));
    }
    if projected_cols.is_null() {
        return Err((
            ScandalStatus::InvalidArg,
            "projected_cols must not be null when num_cols > 0".to_owned(),
        ));
    }
    // SAFETY: Caller guarantees `projected_cols` points to `num_cols` C-string pointers.
    let col_ptrs = unsafe { std::slice::from_raw_parts(projected_cols, num_cols) };
    let mut indices: Vec<usize> = Vec::with_capacity(num_cols);
    for (idx, &ptr) in col_ptrs.iter().enumerate() {
        // SAFETY: Each pointer is validated in `cstr_to_str`.
        let name = unsafe { cstr_to_str(ptr, &format!("projected_cols[{idx}]"))? };
        let (col_idx, _) = table_schema.column_with_name(name).ok_or_else(|| {
            (
                ScandalStatus::Format,
                format!("column '{name}' not found in table schema"),
            )
        })?;
        if indices.contains(&col_idx) {
            return Err((
                ScandalStatus::InvalidArg,
                format!("duplicate projected column '{name}'"),
            ));
        }
        indices.push(col_idx);
    }
    ArrowProjection::try_new(table_schema, &indices)
        .map_err(|e| (ScandalStatus::Internal, e.to_string()))
}

fn default_full_scan_workers() -> usize {
    // FFI host boundary (not sans-IO core): query host CPU count for sync pull worker pool sizing.
    #[allow(clippy::disallowed_methods)]
    std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
}

#[allow(clippy::too_many_arguments)]
fn open_scan_stream(
    rt: &ScandalRuntime,
    tbl: &ScandalTable,
    plan: Arc<Plan>,
    projected_cols: *const *const c_char,
    num_cols: usize,
    options: ScandalScanOptions,
    default_workers: usize,
    out_stream: *mut FFI_ArrowArrayStream,
) -> FfiResult<()> {
    let out_stream = require_out(out_stream, "out_stream")?;
    let route = tbl.bind(rt)?;
    // SAFETY: `projected_cols` and `num_cols` are validated inside `parse_projection`.
    let parsed = unsafe { parse_projection(tbl.schema.as_ref(), projected_cols, num_cols)? };

    let scan_order = ScandalScanOrder::try_from(options.order)?;
    let num_workers = if options.num_workers == 0 {
        default_workers
    } else {
        options.num_workers
    }
    .max(1);

    let request = ScanRequest::project_columns(plan.dtype(), None, parsed.column_selection.clone())
        .map_err(|e| {
            (
                ScandalStatus::Internal,
                format!("failed to compile scan request: {e}"),
            )
        })?;
    let mut builder = rt
        .inner
        .scan_builder(plan, request, scan_order.into())
        .map_err(|e| (ScandalStatus::Internal, format!("failed to bind scan: {e}")))?
        .with_session(rt.session.clone())
        .with_expected_workers(num_workers);
    if options.limit >= 0 {
        let lim = u64::try_from(options.limit).unwrap_or(u64::MAX);
        builder = builder.with_row_limit(lim);
    }
    let scan = Arc::new(builder.start());
    let exec_ctx = ExecutionCtx::new(scan.session().clone());
    let export_opts = ArrowExportOptions::default().with(CompactBuffers(false));
    let scanner = SyncArrayScanner::try_new(scan, num_workers, rt.io_driver())
        .map_err(|e| (ScandalStatus::Internal, e.to_string()))?;
    let reader = ScandalStreamReader {
        scanner,
        exporter: ArrowBatchExport::from_projection(&parsed, &rt.session),
        _route: route,
        exec_ctx,
        export_opts,
    };
    let ffi_stream = FFI_ArrowArrayStream::new(Box::new(reader));
    // SAFETY: `out_stream` was checked non-null and is valid for writes.
    unsafe { std::ptr::write(out_stream, ffi_stream) };
    Ok(())
}

/// Opens a full-table scan and populates `out_stream` with an `FFI_ArrowArrayStream`.
///
/// Pass `num_cols = 0` (with `projected_cols = NULL`) to scan all columns.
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
    let opts = ScandalScanOptions {
        order: ScandalScanOrder::Unordered as u32,
        limit,
        num_workers: 0,
    };
    scandal_scan_open_with_options(
        runtime,
        table,
        projected_cols,
        num_cols,
        &raw const opts,
        out_stream,
        out_err,
    )
}

/// Opens a full-table scan with explicit [`ScandalScanOptions`] and populates `out_stream`.
///
/// Pass `num_cols = 0` (with `projected_cols = NULL`) to scan all columns.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_scan_open_with_options(
    runtime: *mut ScandalRuntime,
    table: *const ScandalTable,
    projected_cols: *const *const c_char,
    num_cols: usize,
    options: *const ScandalScanOptions,
    out_stream: *mut FFI_ArrowArrayStream,
    out_err: *mut ScandalError,
) -> ScandalStatus {
    ffi_guard(out_err, || {
        // SAFETY: Caller guarantees non-null pointers are valid handles.
        let rt = unsafe { require_ref(runtime, "runtime")? };
        let tbl = unsafe { require_ref(table, "table")? };
        let opts = *unsafe { require_ref(options, "options")? };
        open_scan_stream(
            rt,
            tbl,
            Arc::clone(&tbl.plan),
            projected_cols,
            num_cols,
            opts,
            default_full_scan_workers(),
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
    let opts = ScandalScanOptions {
        order: ScandalScanOrder::Unordered as u32,
        limit,
        num_workers: 1,
    };
    scandal_scan_open_split_with_options(
        runtime,
        table,
        splits,
        split_idx,
        projected_cols,
        num_cols,
        &raw const opts,
        out_stream,
        out_err,
    )
}

/// Opens a scan over a single split from `splits` with explicit [`ScandalScanOptions`].
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_scan_open_split_with_options(
    runtime: *mut ScandalRuntime,
    table: *const ScandalTable,
    splits: *const ScandalSplits,
    split_idx: usize,
    projected_cols: *const *const c_char,
    num_cols: usize,
    options: *const ScandalScanOptions,
    out_stream: *mut FFI_ArrowArrayStream,
    out_err: *mut ScandalError,
) -> ScandalStatus {
    ffi_guard(out_err, || {
        // SAFETY: Caller guarantees non-null pointers are valid handles.
        let rt = unsafe { require_ref(runtime, "runtime")? };
        let tbl = unsafe { require_ref(table, "table")? };
        let sp = unsafe { require_ref(splits, "splits")? };
        let opts = *unsafe { require_ref(options, "options")? };
        if !Arc::ptr_eq(&sp.root, &tbl.plan) {
            return Err((
                ScandalStatus::InvalidArg,
                "splits belong to a different table".to_owned(),
            ));
        }
        let split = sp.splits.get(split_idx).ok_or_else(|| {
            (
                ScandalStatus::InvalidArg,
                format!(
                    "split_idx {split_idx} out of bounds (len {})",
                    sp.splits.len()
                ),
            )
        })?;
        open_scan_stream(
            rt,
            tbl,
            Arc::clone(&split.plan),
            projected_cols,
            num_cols,
            opts,
            1,
            out_stream,
        )
    })
}
