//! Project decoded struct fields without decoding their children.

use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail};

use super::FieldMaskOps;

impl FieldMaskOps {
    /// FieldTable uses named paths even when a sorted driver starts from
    /// ordinals. A duplicate would silently redirect a key or payload slot.
    pub(crate) fn check_names(dtype: &DType) -> VortexResult<()> {
        if let DType::Struct(fields, _) = dtype {
            for (ordinal, name) in fields.names().iter().enumerate() {
                if fields.find(name) != Some(ordinal) {
                    vortex_bail!("ambiguous physical field {name}");
                }
            }
        }
        Ok(())
    }

    /// Apply a residual projection, materializing only the struct parents
    /// whose shape changes. Keep child encodings and parent validity.
    pub(crate) fn project_struct(
        cached: ArrayRef,
        projected_dtype: &DType,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        if cached.dtype() == projected_dtype {
            return Ok(cached);
        }
        let DType::Struct(want_sf, _) = projected_dtype else {
            return Ok(cached);
        };
        Self::check_names(cached.dtype())?;
        let st = cached.execute::<StructArray>(ctx)?;
        let mut fields = Vec::with_capacity(want_sf.nfields());
        for (idx, fname) in want_sf.names().iter().enumerate() {
            let f = st.unmasked_field_by_name(fname)?.clone();
            if let Some(want_ft) = want_sf.field_by_index(idx) {
                fields.push(Self::project_struct(f, &want_ft, ctx)?);
            } else {
                fields.push(f);
            }
        }
        Ok(StructArray::try_new(
            want_sf.names().clone(),
            fields,
            st.len(),
            st.struct_validity(),
        )?
        .into_array())
    }
}
