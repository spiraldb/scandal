//! Lance and ScanDAL use different Arrow releases. Only the stable Arrow C
//! data interface crosses this boundary, including the buffer release callbacks.

use arrow::datatypes::{Field, Schema};
use arrow::ffi::FFI_ArrowSchema;
use vortex_array::dtype::DType;
use vortex_arrow::ArrowSessionExt;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use crate::external;

fn field_schema(field: &arrow58::datatypes::Field) -> VortexResult<FFI_ArrowSchema> {
    let schema = arrow58::ffi::FFI_ArrowSchema::try_from(field).map_err(external)?;
    // SAFETY: both repr(C) types implement ArrowSchema. Move the owned
    // descriptor once, preserving the exporter's release callback.
    Ok(unsafe { std::mem::transmute::<arrow58::ffi::FFI_ArrowSchema, FFI_ArrowSchema>(schema) })
}
/// The logical schema in this workspace's Arrow release.
pub fn arrow_schema(schema: &lance_core::datatypes::Schema) -> VortexResult<Schema> {
    schema.validate().map_err(external)?;
    let schema = arrow58::datatypes::Schema::from(schema);
    let fields = schema
        .fields
        .iter()
        .map(|field| Field::try_from(&field_schema(field)?).map_err(external))
        .collect::<VortexResult<Vec<_>>>()?;
    Ok(Schema::new(fields))
}

/// Convert the logical schema using the same field import as decoded values.
pub fn schema_dtype(schema: &lance_core::datatypes::Schema) -> VortexResult<DType> {
    VortexSession::empty()
        .arrow()
        .from_arrow_schema(&arrow_schema(schema)?)
}
