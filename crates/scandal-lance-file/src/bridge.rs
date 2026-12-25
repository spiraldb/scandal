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

/// Precomputed Arrow C-ABI schema and converted `arrow::datatypes::Field` for one Lance column,
/// avoiding per-batch `FFI_ArrowSchema -> arrow::Field` round-trips and session initialization.
#[derive(Debug)]
pub(crate) struct ColumnBridge {
    ffi_schema: FFI_ArrowSchema,
    arrow_field: Field,
}

// SAFETY: `FFI_ArrowSchema` owns immutable C-ABI schema descriptors allocated once during
// `ColumnBridge::try_new`, is only ever shared by immutable reference in `arrow::ffi::from_ffi`,
// and invokes its C release callback once on `Drop`.
unsafe impl Send for ColumnBridge {}
unsafe impl Sync for ColumnBridge {}

impl ColumnBridge {
    pub(crate) fn try_new(schema: &lance_core::datatypes::Schema) -> VortexResult<Self> {
        let arrow58_schema = arrow58::datatypes::Schema::from(schema);
        let field = arrow58_schema
            .fields
            .first()
            .ok_or_else(|| vortex_err!("Missing Lance field"))?;
        let ffi_schema = field_schema(field)?;
        let arrow_field = Field::try_from(&ffi_schema).map_err(external)?;
        Ok(Self {
            ffi_schema,
            arrow_field,
        })
    }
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

pub(crate) fn import(
    batch: &RecordBatch,
    bridge: &ColumnBridge,
    session: &VortexSession,
) -> VortexResult<ArrayRef> {
    let array = arrow58::ffi::FFI_ArrowArray::new(&batch.column(0).to_data());
    // SAFETY: ArrowArray has the same C ABI in both versions. Its buffers
    // belong to the Arrow exporter and `bridge.ffi_schema` matches this column's schema.
    let data = unsafe {
        let array = std::mem::transmute::<arrow58::ffi::FFI_ArrowArray, FFI_ArrowArray>(array);
        from_ffi(array, &bridge.ffi_schema)
    }
    .map_err(external)?;
    session
        .arrow()
        .from_arrow_array(arrow::array::make_array(data), &bridge.arrow_field)
}
