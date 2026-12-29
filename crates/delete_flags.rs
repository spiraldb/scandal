//! A deletion bitmap and the exact count supplied by a table manifest.
use scandal_next::kernel::RowSet;
use scandal_next::condition::{InclusiveUpper, Zone, ZoneTable};
use scandal_next::plan::{Cell, ColumnPlan, Evidence};
use vortex_array::VortexSessionExecute;
use vortex_array::dtype::{DType, Nullability};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_session::VortexSession;

pub fn flags(
    rows: u64,
    set: Cell<RowSet>,
    count: Option<u64>,
    session: &VortexSession,
) -> VortexResult<ColumnPlan> {
    let flags = ColumnPlan::flags(rows, set);
    let Some(deleted) = count else {
        return Ok(flags);
    };
    vortex_ensure!(deleted <= rows, "invalid deletion count");
    if rows == 0 {
        return Ok(flags);
    }
    let zone = Zone {
        min: Some((deleted == rows).into()),
        upper: Some(InclusiveUpper((deleted > 0).into())),
        min_exact: true,
        max_exact: true,
        null_count: Some(0),
        sum: Some(deleted.into()),
        ..Zone::default()
    };
    let table = ZoneTable::from_zones(
        DType::Bool(Nullability::NonNullable),
        [rows].into(),
        &[zone],
        &mut session.create_execution_ctx(),
    )?;
    Ok(flags.with_evidence(Evidence::zones(Cell::ready(table))))
}
