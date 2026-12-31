//! Export ScanDAL batches through the Arrow C Data Interface.
use arrow_array::ffi::FFI_ArrowArray;
use arrow_schema::{Field, ffi::FFI_ArrowSchema};
use scandal::kernel::arrow::ScanArrowExt;
use scandal_c::ffi::*;
use vortex_arrow::{ArrowExportOptions, ArrowSessionExt, CompactBuffers};
use vortex_error::vortex_err;

#[repr(C)]
pub struct ExportOptions {
    pub share_buffers: u8,
}

/// # Safety
/// Supply a live session, readable type bytes and empty Arrow schema storage.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_arrow_schema(
    session: *const scandal_session,
    dtype: scandal_bytes,
    out: *mut FFI_ArrowSchema,
    err: *mut *mut scandal_error,
) -> bool {
    // SAFETY: the caller provides exclusive uninitialized output and borrowed inputs.
    unsafe {
        out.write(FFI_ArrowSchema::empty());
        call(err, false, || {
            let session = get(session);
            let field = session
                .arrow()
                .default_arrow_export_field(&dtype.dtype(session)?)?;
            let schema =
                FFI_ArrowSchema::try_from(&field).map_err(|e| vortex_err!("Arrow schema: {e}"))?;
            *out = schema;
            Ok(true)
        })
    }
}

/// # Safety
/// Return an owned batch once. Supply empty array storage and optionally
/// a valid Arrow schema and options borrowed until this call returns.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_arrow_export(
    batch: *mut scandal_batch,
    schema: *const FFI_ArrowSchema,
    options: *const ExportOptions,
    out: *mut FFI_ArrowArray,
    err: *mut *mut scandal_error,
) -> bool {
    // SAFETY: the host relinquishes the batch and lends separate input and output storage.
    unsafe {
        out.write(FFI_ArrowArray::empty());
        call(err, false, || {
            let batch = take(batch);
            let field = match schema.as_ref() {
                Some(schema) => {
                    Field::try_from(schema).map_err(|e| vortex_err!("Arrow field: {e}"))?
                }
                None => batch
                    .session
                    .arrow()
                    .default_arrow_export_field(batch.batch.array.dtype())?,
            };
            let compact = !options.as_ref().is_some_and(|o| o.share_buffers != 0);
            let options = ArrowExportOptions::default().with(CompactBuffers(compact));
            let (batch, mut ctx) = batch.into_parts();
            let array = batch.array.export_struct(&field, &options, &mut ctx)?;
            *out = FFI_ArrowArray::new(&array.to_data());
            Ok(true)
        })
    }
}
