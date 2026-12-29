//! Reconcile physical columns with the requested DataFusion output.
use std::sync::Arc;

use arrow_array::ArrayRef as ArrowArrayRef;
use arrow_schema::{Field as ArrowField, SchemaRef};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
use datafusion::physical_plan::PlanProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, SchedulingType};
pub(crate) fn reconcile_column_array(
    col: &ArrowArrayRef,
    target_field: &ArrowField,
) -> DFResult<ArrowArrayRef> {
    if col.data_type() == target_field.data_type() {
        return Ok(Arc::clone(col));
    }
    arrow_cast::cast(col.as_ref(), target_field.data_type()).map_err(DataFusionError::from)
}

pub(crate) fn build_plan_properties(schema: &SchemaRef, partitions: usize) -> PlanProperties {
    PlanProperties::new(
        EquivalenceProperties::new(Arc::clone(schema)),
        Partitioning::UnknownPartitioning(partitions.max(1)),
        EmissionType::Incremental,
        Boundedness::Bounded,
    )
    .with_scheduling_type(SchedulingType::Cooperative)
}
