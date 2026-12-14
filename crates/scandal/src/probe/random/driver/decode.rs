//! Output schema for empty point results and key evidence lookup.
use std::sync::Arc;
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::{ArrayRef, Canonical, IntoArray};
use vortex_error::VortexResult;

use super::RandomProbe;
use crate::plan::{FieldMaskOps, FieldSource, Plan};

impl RandomProbe {
    pub(super) fn build_empty_output(&self) -> VortexResult<ArrayRef> {
        let dtype = match self.files.first() {
            Some(file) => {
                let dtype = file.root.dtype();
                FieldMaskOps::project_dtype(dtype, &self.proj_cols.to_field_masks(dtype))
            }
            None => DType::Struct(
                StructFields::new(FieldNames::default(), Vec::new()),
                Nullability::NonNullable,
            ),
        };
        Ok(Canonical::try_empty(&dtype)?.into_array())
    }
}

pub(super) fn unwrap_top_struct(plan: &Plan) -> Option<&Arc<dyn FieldSource>> {
    match plan {
        Plan::Struct { fields, .. } => Some(fields),
        Plan::WithFileMetadata { data, .. }
        | Plan::Zoned { data, .. }
        | Plan::Indexed { data, .. }
        | Plan::Selected { data, .. }
        | Plan::Deleted { data, .. } => unwrap_top_struct(data),
        _ => None,
    }
}
