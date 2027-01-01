//! Iceblood binds columns against the same footer that supplies the scan plan.
use scandal_c::scandal_plan;
use vortex_array::dtype::{DType, PType};
use vortex_error::vortex_err;
use vortex_temporal::datetime::{Date, TimeUnit, Timestamp};

// The caller borrows the field name until the plan is freed.
#[unsafe(no_mangle)]
extern "C" fn ibq_field(
    plan: &scandal_plan,
    index: usize,
    name: &mut *const u8,
    len: &mut usize,
) -> i32 {
    super::run(-1, || {
        let fields = plan
            .plan
            .dtype()
            .as_struct_fields_opt()
            .ok_or_else(|| vortex_err!("expected a struct schema"))?;
        if index >= fields.nfields() {
            return Ok(0);
        }
        let field: &str = fields.names()[index].as_ref();
        *name = field.as_ptr();
        *len = field.len();
        let dtype = fields
            .field_by_index(index)
            .ok_or_else(|| vortex_err!("missing field {index}"))?;
        Ok(match &dtype {
            DType::Primitive(PType::I8 | PType::I16 | PType::I32 | PType::U8 | PType::U16, _) => 1,
            DType::Primitive(PType::I64 | PType::U32, _) => 2,
            DType::Utf8(_) => 3,
            DType::Binary(_) => 4,
            DType::Primitive(PType::F64, _) => 5,
            DType::Extension(ext) if ext.metadata_opt::<Date>() == Some(&TimeUnit::Days) => 6,
            DType::Bool(_) => 7,
            DType::Primitive(PType::F32, _) => 8,
            _ if timestamp_scale(&dtype).is_some() => 9,
            _ => -1,
        })
    })
}

pub(super) fn temporal_scale(dtype: &DType) -> Option<i64> {
    match dtype {
        DType::Extension(ext) if ext.metadata_opt::<Date>() == Some(&TimeUnit::Days) => Some(1),
        _ => timestamp_scale(dtype),
    }
}

// Iceblood's Timestamp is a naive wall time in microseconds.
pub(super) fn timestamp_scale(dtype: &DType) -> Option<i64> {
    let DType::Extension(ext) = dtype else {
        return None;
    };
    let ts = ext.metadata_opt::<Timestamp>()?;
    if ts.tz.is_some() {
        return None;
    }
    match ts.unit {
        TimeUnit::Seconds => Some(1_000_000),
        TimeUnit::Milliseconds => Some(1_000),
        TimeUnit::Microseconds => Some(1),
        _ => None,
    }
}
