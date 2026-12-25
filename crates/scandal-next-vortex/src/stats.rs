//! Statistics as zone tables.

use std::sync::Arc;

use scandal::plan::FieldOrdinal;
use scandal_next::condition::{Zone, ZoneColumns, ZoneTable};
use scandal_next::plan::Cell;
use scandal_vortex::{VortexFileZoneSource, VortexZoneTable};
use vortex_array::arrays::StructArray;
use vortex_array::dtype::FieldPath;
use vortex_array::stats::Stat;
use vortex_error::{VortexResult, vortex_err};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::zoned::Zoned;
use vortex_mask::Mask;

use crate::column::child;
use crate::file::File;
use crate::flat;

/// The whole file as one zone. None if the footer has nothing for the field.
pub(crate) fn file(file: &File, field: FieldOrdinal) -> VortexResult<Option<ZoneTable>> {
    let (Some(stats), root) = (file.footer.statistics(), file.footer.dtype()) else { return Ok(None) };
    let fields = root.as_struct_fields();
    let name = fields.names().get(field.0).ok_or_else(|| vortex_err!("no such field"))?;
    let Some((stats, dtype)) = VortexFileZoneSource::path_stats(stats, root, &FieldPath::from_name(name.clone())) else { return Ok(None) };
    let Some(stats) = VortexFileZoneSource::physical_column_stats(stats, dtype) else { return Ok(None) };
    let zone = Zone { min: stats.min, max: stats.max, null_count: stats.null_count, nan_count: stats.nan_count, max_exact: stats.is_exact };
    let table = ZoneTable::from_zones(dtype.clone(), [file.footer.row_count()].into(), &[zone], &mut file.ctx())?;
    Ok(Some(table.with_exact_bounds(stats.is_exact)))
}

/// The first zone map of a zoned layout, which is the only one that files have. None if this
/// session cannot read it.
pub(crate) fn zones(file: &Arc<File>, layout: &LayoutRef) -> VortexResult<Option<Cell<ZoneTable>>> {
    let zoned = layout.as_::<Zoned>();
    let Some(map) = zoned.zone_maps().first() else { return Ok(None) };
    let (rows, dtype, aggregates) = (layout.row_count(), layout.dtype().clone(), Arc::clone(map.aggregate_fns()));
    let (len, table) = (map.zone_len() as u64, child(layout, 1)?);
    if len == 0 || aggregates.is_empty() || dtype.is_nested() || table.row_count() != rows.div_ceil(len) {
        return Ok(None);
    }
    flat::array(file, &table, move |stats, ctx| {
        let stats = stats.execute::<StructArray>(ctx)?;
        let table = VortexZoneTable::new(&stats, len, rows, dtype.clone(), Arc::clone(&aggregates));
        let mut column = |stat: Stat| match stat.aggregate_fn() {
            Some(stat) => table.proof_column(&stat, ctx),
            None => Ok(None),
        };
        let columns = ZoneColumns {
            min: column(Stat::Min)?,
            max: column(Stat::Max)?,
            null_count: column(Stat::NullCount)?,
            nan_count: column(Stat::NaNCount)?,
            // Maxima that may not bound their zone are gone already.
            max_exact: Mask::new_true(stats.len()),
        };
        let row_ends = (1..=stats.len() as u64).map(|zone| (zone * len).min(rows)).collect();
        ZoneTable::try_new(dtype.clone(), row_ends, columns, ctx)
    })
    .map(Some)
}
