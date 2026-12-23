// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! `RandomProbe` C ABI (`scandal_probe_open`, `scandal_probe_row_ids`, `scandal_probe_free`).

use std::ffi::c_char;
use std::sync::Arc;

use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema, to_ffi};
use arrow_array::{Array, RecordBatch, StructArray};
use arrow_select::concat::concat_batches;
use scandal::host::SyncRandomProber;
use scandal::operator::probe::RandomProbe;
use scandal_tokio::arrow_export::ArrowBatchExport;
use scandal_tokio::runtime::ObjectLease;
use vortex_arrow::ArrowExportOptions;

use crate::error::{
    ScandalError, ScandalStatus, ffi_guard, ffi_void_guard, require_mut, require_out, require_ref,
};
use crate::runtime::{SYNC_DRIVE_POLL_BATCH, ScandalRuntime};
use crate::scan::parse_projection;
use crate::table::ScandalTable;

/// Opaque random-probe handle for point lookups by global row ID.
pub struct ScandalProbe {
    prober: SyncRandomProber,
    exporter: ArrowBatchExport,
    _route: ObjectLease,
}

/// Opens a `RandomProbe` handle on `table` with optional column projection.
///
/// Pass `num_cols = 0` (with `projected_cols = NULL`) to project all columns.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_probe_open(
    runtime: *mut ScandalRuntime,
    table: *const ScandalTable,
    projected_cols: *const *const c_char,
    num_cols: usize,
    out_probe: *mut *mut ScandalProbe,
    out_err: *mut ScandalError,
) -> ScandalStatus {
    ffi_guard(out_err, || {
        // SAFETY: Caller guarantees non-null pointers are valid handles/out-slots.
        let rt = unsafe { require_ref(runtime, "runtime")? };
        let tbl = unsafe { require_ref(table, "table")? };
        let out_probe = require_out(out_probe, "out_probe")?;
        let route = tbl.bind(rt)?;
        let parsed = unsafe { parse_projection(tbl.schema.as_ref(), projected_cols, num_cols)? };
        let proj = parsed.column_selection.clone();

        let probe = RandomProbe::open(
            tbl.probe_plan(proj.clone(), &rt.session)?,
            proj,
            Arc::clone(rt.inner.scheduler()),
        )
        .map_err(|e| {
            (
                ScandalStatus::InvalidArg,
                format!("invalid point probe: {e}"),
            )
        })?;
        let prober = SyncRandomProber::try_new(probe, rt.io_driver(), &rt.session)
            .map_err(|e| (ScandalStatus::Internal, e.to_string()))?
            .with_poll_batch(SYNC_DRIVE_POLL_BATCH);
        let handle = ScandalProbe {
            prober,
            exporter: ArrowBatchExport::from_projection(&parsed, &rt.session),
            _route: route,
        };
        // SAFETY: `out_probe` was checked non-null.
        unsafe { *out_probe = Box::into_raw(Box::new(handle)) };
        Ok(())
    })
}

/// Probes `len` global row IDs and exports the resulting batch via Arrow C Data Interface.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_probe_row_ids(
    probe: *mut ScandalProbe,
    row_ids: *const u64,
    len: usize,
    out_array: *mut FFI_ArrowArray,
    out_schema: *mut FFI_ArrowSchema,
    out_err: *mut ScandalError,
) -> ScandalStatus {
    ffi_guard(out_err, || {
        // SAFETY: Caller guarantees non-null pointers are valid handles/out-slots.
        let p = unsafe { require_mut(probe, "probe")? };
        let out_array = require_out(out_array, "out_array")?;
        let out_schema = require_out(out_schema, "out_schema")?;
        let ids: &[u64] = if len == 0 {
            &[]
        } else {
            if row_ids.is_null() {
                return Err((
                    ScandalStatus::InvalidArg,
                    "row_ids must not be null when len > 0".to_owned(),
                ));
            }
            // SAFETY: `row_ids` was checked non-null for `len > 0`.
            unsafe { std::slice::from_raw_parts(row_ids, len) }
        };

        let raw_batches = p
            .prober
            .probe_global_row_ids(ids.iter().copied())
            .map_err(|e| {
                let is_io = std::iter::successors(std::error::Error::source(&e), |s| s.source())
                    .any(|s| s.is::<std::io::Error>());
                let status = if is_io {
                    ScandalStatus::Io
                } else {
                    ScandalStatus::Internal
                };
                (status, format!("probe failed: {e}"))
            })?;

        // Keep default `CompactBuffers(true)` on sparse point probes so small slices
        // do not pin full 64K-row Vortex segments across the C FFI boundary.
        let export_opts = ArrowExportOptions::default();
        let exec_ctx = p.prober.execution_ctx_mut();
        let mut batches = Vec::with_capacity(raw_batches.len());
        for pb in raw_batches {
            batches.push(
                p.exporter
                    .export(pb.batch, &export_opts, exec_ctx)
                    .map_err(|e| {
                        (
                            ScandalStatus::Internal,
                            format!("failed to convert probe batch to Arrow: {e}"),
                        )
                    })?,
            );
        }

        let schema = p.exporter.schema();
        let combined = if batches.is_empty() {
            RecordBatch::new_empty(Arc::clone(schema))
        } else if batches.len() == 1 {
            batches.remove(0)
        } else {
            concat_batches(schema, &batches).map_err(|e| {
                (
                    ScandalStatus::Internal,
                    format!("failed to concat probe batches: {e}"),
                )
            })?
        };

        let struct_arr = StructArray::from(combined);
        let (ffi_arr, ffi_sch) = to_ffi(&struct_arr.into_data()).map_err(|e| {
            (
                ScandalStatus::Internal,
                format!("failed to export probe batch via Arrow FFI: {e}"),
            )
        })?;
        // SAFETY: `out_array` and `out_schema` were checked non-null and are valid for writes.
        unsafe {
            std::ptr::write(out_array, ffi_arr);
            std::ptr::write(out_schema, ffi_sch);
        }
        Ok(())
    })
}

/// Frees a `ScandalProbe` created by `scandal_probe_open`.
#[unsafe(no_mangle)]
#[allow(unsafe_code)]
pub extern "C" fn scandal_probe_free(probe: *mut ScandalProbe) {
    ffi_void_guard(|| {
        if !probe.is_null() {
            // SAFETY: `probe` was allocated with `Box::into_raw`.
            unsafe { drop(Box::from_raw(probe)) };
        }
    });
}
