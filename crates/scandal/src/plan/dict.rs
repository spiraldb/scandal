//! `Plan::Dict` struct projection pushdown helpers.

use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use super::Plan;
use super::traits::{ColMask, FieldId, FieldTable, ShareId};

#[derive(Debug)]
struct ProjectedFieldTable {
    dtype: DType,
    fields: Vec<(FieldId, Arc<Plan>)>,
}

impl FieldTable for ProjectedFieldTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn fields(&self, cols: &ColMask) -> VortexResult<Vec<(FieldId, Arc<Plan>)>> {
        Ok(self
            .fields
            .iter()
            .filter(|(id, _)| cols.contains(*id))
            .cloned()
            .collect())
    }
}

/// Helper for pushing field projections through `Plan::Dict` into `values`.
#[derive(Debug, Default)]
pub struct DictPushdown;

impl DictPushdown {
    /// Pushes `cols` into `values` when `values` is a `Plan::Struct`, preserving `codes` and `share_id`.
    pub fn push_struct_projection(
        codes: Arc<Plan>,
        values: Arc<Plan>,
        all_values_referenced: bool,
        share_id: ShareId,
        cols: &ColMask,
    ) -> VortexResult<Plan> {
        match values.as_ref() {
            Plan::Struct { row_count, fields } => {
                let projected = fields.fields(cols)?;
                let projected_dtype = Self::project_dtype(fields.dtype(), &projected, cols);
                let projected_table = Arc::new(ProjectedFieldTable {
                    dtype: projected_dtype,
                    fields: projected,
                });
                Ok(Plan::Dict {
                    codes,
                    values: Arc::new(Plan::Struct {
                        row_count: *row_count,
                        fields: projected_table,
                    }),
                    all_values_referenced,
                    share_id,
                })
            }
            _ => Ok(Plan::Dict {
                codes,
                values,
                all_values_referenced,
                share_id,
            }),
        }
    }

    fn project_dtype(
        dtype: &DType,
        projected: &[(FieldId, Arc<Plan>)],
        cols: &ColMask,
    ) -> DType {
        if cols.is_all() {
            return dtype.clone();
        }
        if let DType::Struct(sf, nullability) = dtype {
            let names: Vec<_> = projected
                .iter()
                .filter_map(|(id, _)| sf.field_name(id.0).cloned())
                .collect();
            if names.len() == projected.len() {
                if let Ok(proj_sf) = sf.project(&names) {
                    return DType::Struct(proj_sf, *nullability);
                }
            }
        }
        dtype.clone()
    }
}
