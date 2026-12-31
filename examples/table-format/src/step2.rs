use std::sync::Arc;

use scandal::condition::{InclusiveUpper, Zone, ZoneTable};
use scandal::plan::{Cell, FieldOrdinal, Plan};
use vortex_array::ExecutionCtx;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_session::VortexSession;

use crate::Manifest;

pub(crate) fn attach_day_zones(
    plan: Plan,
    manifest: &Arc<Manifest>,
    ends: Arc<[u64]>,
    dtype: &DType,
    session: &VortexSession,
) -> Plan {
    if manifest
        .files
        .iter()
        .all(|f| f.min_day.is_none() && f.max_day.is_none())
    {
        return plan;
    }

    let Some(ordinal) = dtype.as_struct_fields().find("day") else {
        return plan;
    };
    let Some(day_type) = dtype.as_struct_fields().field_by_index(ordinal) else {
        return plan;
    };
    let session = session.clone();
    let zones = Cell::zones(Cell::ready(Arc::clone(manifest)), move |m| {
        let bounds: Vec<Zone> = m
            .files
            .iter()
            .map(|f| Zone {
                min: f.min_day.map(Scalar::from),
                upper: f.max_day.map(|v| InclusiveUpper(Scalar::from(v))),
                ..Zone::default()
            })
            .collect();
        ZoneTable::from_zones(
            day_type.clone(),
            Arc::clone(&ends),
            &bounds,
            &mut ExecutionCtx::new(session.clone()),
        )
    });
    plan.with_field_zones(move |path| (path == [FieldOrdinal(ordinal)]).then(|| zones.clone()))
}
