//! `Plan::Dict` struct projection pushdown helpers.

use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use super::Plan;
use super::traits::{ColMask, FieldMask, FieldMaskOps, FieldTable, ShareId};

#[derive(Debug)]
struct ProjectedFieldTable {
    dtype: DType,
    fields: Vec<Arc<Plan>>,
}

impl FieldTable for ProjectedFieldTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn fields(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let indices = FieldMaskOps::resolve_struct_indices(&self.dtype, masks);
        Ok(indices
            .into_iter()
            .filter_map(|idx| self.fields.get(idx).cloned().map(|p| (idx, p)))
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
                let masks = cols.to_field_masks(fields.dtype());
                let projected = fields.fields(&masks)?;
                let projected_dtype = Self::project_dtype(fields.dtype(), &projected, &masks);
                let projected_plans = projected.into_iter().map(|(_, p)| p).collect();
                let projected_table = Arc::new(ProjectedFieldTable {
                    dtype: projected_dtype,
                    fields: projected_plans,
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
        projected: &[(usize, Arc<Plan>)],
        masks: &[FieldMask],
    ) -> DType {
        if masks.iter().any(FieldMask::matches_all) {
            return dtype.clone();
        }
        if let DType::Struct(sf, nullability) = dtype {
            let names: Vec<_> = projected
                .iter()
                .filter_map(|(idx, _)| sf.field_name(*idx).cloned())
                .collect();
            if names.len() == projected.len()
                && let Ok(proj_sf) = sf.project(&names)
            {
                return DType::Struct(proj_sf, *nullability);
            }
        }
        dtype.clone()
    }
}
