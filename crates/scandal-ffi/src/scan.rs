// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! `Scan` -> Arrow C Data Interface (`FFI_ArrowArrayStream`) bridge.

use std::ffi::c_char;
use std::sync::Arc;

use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_array::{RecordBatch, RecordBatchReader, StructArray};
use arrow_schema::{ArrowError, Field, Schema, SchemaRef};
use scandal::host::SyncArrayScanner;
use scandal::operator::scan::ScanOrder;
use scandal::operator::scan::ScanRequest;
use scandal::{ColumnSelection, FieldOrdinal, Plan};
use scandal_tokio::runtime::ObjectLease;
use vortex_array::ExecutionCtx;
use vortex_arrow::{ArrowExportOptions, CompactBuffers, ExecuteArrowExt};

use crate::error::{FfiResult, ScandalError, ScandalStatus, cstr_to_str, ffi_guard};
use crate::runtime::ScandalRuntime;
use crate::split::ScandalSplits;
use crate::table::ScandalTable;

struct ScandalStreamReader {
    scanner: SyncArrayScanner,
    schema: SchemaRef,
    col_perm: Vec<usize>,
    is_identity_perm: bool,
    _route: ObjectLease,
    exec_ctx: ExecutionCtx,
    export_opts: ArrowExportOptions,
}

impl Iterator for ScandalStreamReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.scanner.next_array() {
            Ok(Some(arr)) => {
                let arrow_arr = match arr.execute_arrow_with_options(
                    None,
                    &self.export_opts,
                    &mut self.exec_ctx,
                ) {
                    Ok(a) => a,
                    Err(e) => return Some(Err(ArrowError::ExternalError(Box::new(e)))),
                };
                let Some(sa) = arrow_arr.as_any().downcast_ref::<StructArray>() else {
                    return Some(Err(ArrowError::ExternalError(Box::new(
                        std::io::Error::other("expected StructArray from vortex_arrow"),
                    ))));
                };
                let batch = RecordBatch::from(sa);
                if self.is_identity_perm {
                    Some(Ok(batch))
                } else {
                    Some(permute_record_batch(&batch, &self.schema, &self.col_perm))
                }
            }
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

pub(crate) fn permute_record_batch(
    batch: &RecordBatch,
    target_schema: &SchemaRef,
    col_perm: &[usize],
) -> Result<RecordBatch, ArrowError> {
    let cols = col_perm
        .iter()
        .map(|&idx| {
            batch.columns().get(idx).cloned().ok_or_else(|| {
                ArrowError::InvalidArgumentError(format!("column index {idx} out of bounds"))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(Arc::clone(target_schema), cols)
}

pub(crate) struct ParsedProjection {
    pub(crate) column_selection: Option<ColumnSelection>,
    #[allow(dead_code)]
    pub(crate) canonical_schema: SchemaRef,
    pub(crate) projected_schema: SchemaRef,
    pub(crate) col_perm: Vec<usize>,
    pub(crate) is_identity_perm: bool,
}

#[allow(unsafe_code)]
pub(crate) unsafe fn parse_projection(
    table_schema: &Schema,
    projected_cols: *const *const c_char,
    num_cols: usize,
) -> FfiResult<ParsedProjection> {
    if num_cols == 0 {
        let full = Arc::new(table_schema.clone());
        return Ok(ParsedProjection {
            column_selection: None,
            canonical_schema: Arc::clone(&full),
            projected_schema: full,
            col_perm: Vec::new(),
            is_identity_perm: true,
        });
    }
    if projected_cols.is_null() {
        return Err((
            ScandalStatus::InvalidArg,
            "projected_cols must not be null when num_cols > 0".to_owned(),
        ));
    }
    // SAFETY: Caller guarantees `projected_cols` points to `num_cols` C-string pointers.
    let col_ptrs = unsafe { std::slice::from_raw_parts(projected_cols, num_cols) };
    let mut fields: Vec<Field> = Vec::with_capacity(num_cols);
    let mut field_ordinals: Vec<FieldOrdinal> = Vec::with_capacity(num_cols);
    for (idx, &ptr) in col_ptrs.iter().enumerate() {
        // SAFETY: Each pointer is validated in `cstr_to_str`.
        let name = unsafe { cstr_to_str(ptr, &format!("projected_cols[{idx}]"))? };
        let (col_idx, field) = table_schema.column_with_name(name).ok_or_else(|| {
            (
                ScandalStatus::Format,
                format!("column '{name}' not found in table schema"),
            )
        })?;
        let fid = FieldOrdinal(col_idx);
        if field_ordinals.contains(&fid) {
            return Err((
                ScandalStatus::InvalidArg,
                format!("duplicate projected column '{name}'"),
            ));
        }
        field_ordinals.push(fid);
        fields.push(field.clone());
    }
    let mut sorted_ids = field_ordinals.clone();
    sorted_ids.sort_unstable();
    let canonical_fields: Vec<Field> = sorted_ids
        .iter()
        .map(|fid| table_schema.field(fid.0).clone())
        .collect();
    let col_perm: Vec<usize> = field_ordinals
        .iter()
        .map(|fid| sorted_ids.binary_search(fid).unwrap_or(0))
        .collect();
    let is_identity_perm = col_perm.iter().enumerate().all(|(i, &p)| i == p);
    let mask = ColumnSelection::from_indices(sorted_ids);
    let canonical_schema = Arc::new(Schema::new_with_metadata(
        canonical_fields,
        table_schema.metadata().clone(),
    ));
    let projected_schema = Arc::new(Schema::new_with_metadata(
        fields,
        table_schema.metadata().clone(),
    ));
    Ok(ParsedProjection {
        column_selection: Some(mask),
        canonical_schema,
        projected_schema,
        col_perm,
        is_identity_perm,
    })
}

#[allow(clippy::too_many_arguments)]
fn open_scan_stream(
    rt: &ScandalRuntime,
    tbl: &ScandalTable,
    plan: Arc<Plan>,
    projected_cols: *const *const c_char,
    num_cols: usize,
    limit: i64,
    num_workers: usize,
    out_stream: *mut FFI_ArrowArrayStream,
) -> FfiResult<()> {
    if out_stream.is_null() {
        return Err((
            ScandalStatus::InvalidArg,
            "out_stream must not be null".to_owned(),
        ));
    }
    let route = tbl.bind(rt)?;
    // SAFETY: `projected_cols` and `num_cols` are validated inside `parse_projection`.
    let parsed = unsafe { parse_projection(tbl.schema.as_ref(), projected_cols, num_cols)? };

    let request = ScanRequest::project_columns(
        plan.dtype(),
        None,
        parsed.column_selection.unwrap_or_else(ColumnSelection::all),
    )
    .map_err(|e| {
        (
            ScandalStatus::Internal,
            format!("failed to compile scan request: {e}"),
        )
    })?;
    let mut builder = rt
        .inner
        .scan_builder(plan, request, ScanOrder::Unordered)
        .map_err(|e| (ScandalStatus::Internal, format!("failed to bind scan: {e}")))?
        .with_expected_workers(num_workers.max(1));
    if limit >= 0 {
        let lim = u64::try_from(limit).unwrap_or(u64::MAX);
        builder = builder.with_row_limit(lim);
    }
    let scan = Arc::new(builder.start());
    let exec_ctx = ExecutionCtx::new(scan.session().clone());
    let export_opts = ArrowExportOptions::default().with(CompactBuffers(false));
    let scanner = SyncArrayScanner::try_new(scan, num_workers.max(1), rt.io_driver())
        .map_err(|e| (ScandalStatus::Internal, e.to_string()))?;
    let reader = ScandalStreamReader {
        scanner,
        schema: parsed.projected_schema,
        col_perm: parsed.col_perm,
        is_identity_perm: parsed.is_identity_perm,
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
            return Err((
                ScandalStatus::InvalidArg,
                "runtime must not be null".to_owned(),
            ));
        }
        if table.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "table must not be null".to_owned(),
            ));
        }
        // SAFETY: `runtime` and `table` are non-null and valid.
        let rt = unsafe { &*runtime };
        // SAFETY: `table` is non-null and valid.
        let tbl = unsafe { &*table };
        // FFI host boundary (not sans-IO core): query host CPU count for sync pull worker pool sizing.
        #[allow(clippy::disallowed_methods)]
        let num_workers =
            std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
        open_scan_stream(
            rt,
            tbl,
            Arc::clone(&tbl.plan),
            projected_cols,
            num_cols,
            limit,
            num_workers,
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
            return Err((
                ScandalStatus::InvalidArg,
                "runtime must not be null".to_owned(),
            ));
        }
        if table.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "table must not be null".to_owned(),
            ));
        }
        if splits.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "splits must not be null".to_owned(),
            ));
        }
        // SAFETY: `runtime`, `table`, and `splits` are non-null and valid.
        let rt = unsafe { &*runtime };
        // SAFETY: `table` is non-null and valid.
        let tbl = unsafe { &*table };
        // SAFETY: `splits` is non-null and valid.
        let sp = unsafe { &*splits };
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
            limit,
            1,
            out_stream,
        )
    })
}
