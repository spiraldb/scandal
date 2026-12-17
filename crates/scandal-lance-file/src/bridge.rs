//! Lance and Scandal use different Arrow releases. Only the stable Arrow C
//! data interface crosses this boundary, including the buffer release callbacks.

use arrow::datatypes::{Field, Schema};
use arrow::ffi::{FFI_ArrowArray, FFI_ArrowSchema, from_ffi};
use arrow58::record_batch::RecordBatch;
use vortex_array::{ArrayRef, dtype::DType};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::external;

fn field_schema(field: &arrow58::datatypes::Field) -> VortexResult<FFI_ArrowSchema> {
    let schema = arrow58::ffi::FFI_ArrowSchema::try_from(field).map_err(external)?;
    // SAFETY: both repr(C) types implement ArrowSchema. Move the owned
    // descriptor once, preserving the exporter's release callback.
    Ok(unsafe { std::mem::transmute::<arrow58::ffi::FFI_ArrowSchema, FFI_ArrowSchema>(schema) })
}

/// Convert the logical schema using the same field import as decoded values.
pub fn schema_dtype(schema: &lance_core::datatypes::Schema) -> VortexResult<DType> {
    schema.validate().map_err(external)?;
    let schema = arrow58::datatypes::Schema::from(schema);
    let fields = schema
        .fields
        .iter()
        .map(|field| Field::try_from(&field_schema(field)?).map_err(external))
        .collect::<VortexResult<Vec<_>>>()?;
    VortexSession::empty()
        .arrow()
        .from_arrow_schema(&Schema::new(fields))
}

pub(crate) fn import(batch: &RecordBatch) -> VortexResult<ArrayRef> {
    let field = batch
        .schema_ref()
        .fields
        .first()
        .ok_or_else(|| vortex_err!("Missing Lance field"))?;
    let schema = field_schema(field)?;
    let array = arrow58::ffi::FFI_ArrowArray::new(&batch.column(0).to_data());
    // SAFETY: ArrowArray has the same C ABI in both versions. Its buffers
    // belong to the Arrow exporter and the matching field is from this batch.
    let data = unsafe {
        let array = std::mem::transmute::<arrow58::ffi::FFI_ArrowArray, FFI_ArrowArray>(array);
        from_ffi(array, &schema)
    }
    .map_err(external)?;
    VortexSession::empty().arrow().from_arrow_array(
        arrow::array::make_array(data),
        &Field::try_from(&schema).map_err(external)?,
    )
}
