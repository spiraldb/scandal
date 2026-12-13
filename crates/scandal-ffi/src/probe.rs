// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! `RandomProbe` C ABI (`scandal_probe_open`, `scandal_probe_row_ids`, `scandal_probe_free`).

use std::ffi::c_char;
use std::sync::Arc;

use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema, to_ffi};
use arrow_array::{Array, RecordBatch, StructArray};
use arrow_schema::SchemaRef;
use arrow_select::concat::concat_batches;
use scandal::ColMask;
use scandal::host::HostIoDriver;
use scandal::io::IoScheduler;
use scandal::operator::probe::{RandomProbe, RandomProbeProgress, RandomProbeWave};
use scandal_tokio::runtime::ObjectLease;
use vortex::VortexSessionDefault;
use vortex_array::VortexSessionExecute;
use vortex_arrow::ExecuteArrowExt;
use vortex_session::VortexSession;

use crate::error::{ScandalError, ScandalStatus, ffi_guard, ffi_void_guard};
use crate::runtime::ScandalRuntime;
use crate::scan::{parse_projection, permute_record_batch};
use crate::table::ScandalTable;

/// Opaque random-probe handle for point lookups by global row ID.
pub struct ScandalProbe {
    probe: RandomProbe,
    scheduler: Arc<IoScheduler>,
    io_driver: Arc<dyn HostIoDriver>,
    session: VortexSession,
    schema: SchemaRef,
    col_perm: Vec<usize>,
    is_identity_perm: bool,
    _route: ObjectLease,
}

/// Opens a `RandomProbe` handle on `table` with optional column projection.
///
/// Pass `projected_cols = NULL` or `num_cols = 0` to project all columns.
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
        if out_probe.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "out_probe must not be null".to_owned(),
            ));
        }
        // SAFETY: `runtime` and `table` are non-null and valid.
        let rt = unsafe { &*runtime };
        // SAFETY: `table` is non-null and valid.
        let tbl = unsafe { &*table };
        let route = tbl.bind(rt)?;
        // SAFETY: `projected_cols` and `num_cols` are validated inside `parse_projection`.
        let parsed = unsafe { parse_projection(tbl.schema.as_ref(), projected_cols, num_cols)? };
        let proj = parsed.col_mask.unwrap_or_else(ColMask::all);

        let scheduler = Arc::clone(rt.inner.scheduler());
        let session = VortexSession::default();
        let probe = RandomProbe::open(
            tbl.probe_plan(proj.clone(), &session)?,
            proj,
            Arc::clone(&scheduler),
        );
        let handle = ScandalProbe {
            probe,
            scheduler,
            io_driver: rt.io_driver(),
            session,
            schema: parsed.projected_schema,
            col_perm: parsed.col_perm,
            is_identity_perm: parsed.is_identity_perm,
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
        if probe.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "probe must not be null".to_owned(),
            ));
        }
        if out_array.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "out_array must not be null".to_owned(),
            ));
        }
        if out_schema.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "out_schema must not be null".to_owned(),
            ));
        }
        if len > 0 && row_ids.is_null() {
            return Err((
                ScandalStatus::InvalidArg,
                "row_ids must not be null when len > 0".to_owned(),
            ));
        }
        // SAFETY: `probe` is non-null and valid.
        let p = unsafe { &mut *probe };
        let ids: &[u64] = if len == 0 {
            &[]
        } else {
            // SAFETY: `row_ids` was checked non-null for `len > 0`.
            unsafe { std::slice::from_raw_parts(row_ids, len) }
        };

        let mut batches: Vec<RecordBatch> = Vec::new();
        if !ids.is_empty() {
            let wave = RandomProbeWave::from_global_row_ids(ids.iter().copied());
            p.probe.push_input(wave).map_err(|e| {
                (
                    ScandalStatus::Internal,
                    format!("failed to push probe wave: {e}"),
                )
            })?;

            loop {
                match p
                    .probe
                    .step()
                    .map_err(|e| (ScandalStatus::Internal, format!("probe step failed: {e}")))?
                {
                    RandomProbeProgress::Batch(pb) => {
                        let mut ctx = p.session.create_execution_ctx();
                        let arrow_arr = pb.batch.execute_arrow(None, &mut ctx).map_err(|e| {
                            (
                                ScandalStatus::Internal,
                                format!("failed to convert probe batch to Arrow: {e}"),
                            )
                        })?;
                        let struct_arr = arrow_arr
                            .as_any()
                            .downcast_ref::<StructArray>()
                            .ok_or_else(|| {
                                (
                                    ScandalStatus::Internal,
                                    "probe batch is not a StructArray".to_owned(),
                                )
                            })?;
                        batches.push(RecordBatch::from(struct_arr));
                    }
                    RandomProbeProgress::Blocked(waiter) => {
                        let completed = p.io_driver.drive_sync(&p.scheduler, 64);
                        // A deferred decoder may have woken itself during the poll.
                        if completed == 0 && !waiter.has_advanced() {
                            return Err((
                                ScandalStatus::Internal,
                                "probe stalled with no pending I/O".to_owned(),
                            ));
                        }
                    }
                    RandomProbeProgress::Yield => {}
                    RandomProbeProgress::NeedInput => break,
                    RandomProbeProgress::Done => {
                        return Err((
                            ScandalStatus::Internal,
                            "reusable probe ended unexpectedly".to_owned(),
                        ));
                    }
                }
            }
        }

        let combined = if batches.is_empty() {
            RecordBatch::new_empty(Arc::clone(&p.schema))
        } else {
            let merged = if batches.len() == 1 {
                batches.remove(0)
            } else {
                let schema = batches[0].schema();
                concat_batches(&schema, &batches).map_err(|e| {
                    (
                        ScandalStatus::Internal,
                        format!("failed to concat probe batches: {e}"),
                    )
                })?
            };
            if p.is_identity_perm {
                merged
            } else {
                permute_record_batch(&merged, &p.schema, &p.col_perm).map_err(|e| {
                    (
                        ScandalStatus::Internal,
                        format!("failed to permute probe batch columns: {e}"),
                    )
                })?
            }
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
