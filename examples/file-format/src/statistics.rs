use std::sync::Arc;

use scandal::condition::{InclusiveUpper, ZoneColumns, ZoneTable};
use scandal::plan::{Cell, Plan, Shape};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability::NonNullable, PType};
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_mask::Mask;

use crate::File;
use crate::fixture::Footer;

impl File {
    pub(crate) fn statistics_plan(&self, footer: Footer) -> VortexResult<Plan> {
        let Footer { groups, bounds } = footer;
        let plan = self.groups(groups, Self::ids, Self::statuses)?;
        self.with_statistics(plan, &bounds)
    }

    pub(crate) fn with_statistics(&self, plan: Plan, bounds: &[(i64, i64)]) -> VortexResult<Plan> {
        let Shape::Concat { row_ends, .. } = plan.shape() else {
            unreachable!()
        };
        let mins = PrimitiveArray::from_iter(bounds.iter().map(|g| g.0)).into_array();
        let maxs = PrimitiveArray::from_iter(bounds.iter().map(|g| g.1)).into_array();
        let zones = ZoneTable::try_new(
            DType::Primitive(PType::I64, NonNullable),
            Arc::clone(row_ends),
            ZoneColumns {
                min: Some(mins),
                upper: Some(InclusiveUpper(maxs)),
                min_exact: Some(Mask::new_true(bounds.len())),
                max_exact: Some(Mask::new_true(bounds.len())),
                ..Default::default()
            },
            &mut ExecutionCtx::new(self.session.clone()),
        )?;
        let zones = Cell::ready(zones);
        Ok(plan.with_field_zones(move |path| {
            matches!(path, [field] if field.0 == 0).then(|| zones.clone())
        }))
    }
}
