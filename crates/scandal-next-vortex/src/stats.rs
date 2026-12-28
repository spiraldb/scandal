//! Statistics as zone tables.

use std::sync::Arc;

use scandal::plan::FieldOrdinal;
use scandal_next::condition::{InclusiveUpper, Zone, ZoneColumns, ZoneTable};
use scandal_next::plan::Cell;
use scandal_vortex::{VortexFileZoneSource, VortexZoneTable};
use vortex_array::aggregate_fn::fns::{sum::Sum, sum_v2::SumV2};
use vortex_array::aggregate_fn::{AggregateArgs, AggregateFnRef, AggregateFnVTable};
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::dtype::DType;
use vortex_array::dtype::FieldPath;
use vortex_array::stats::Stat;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_layout::LayoutRef;
use vortex_layout::layouts::zoned::Zoned;

use crate::column::child;
use crate::file::File;
use crate::flat;

/// The whole file as one zone. None if the footer has nothing for the field.
pub(crate) fn file(file: &File, path: &[FieldOrdinal]) -> VortexResult<Option<ZoneTable>> {
    let (Some(stats), root) = (file.footer.statistics(), file.footer.dtype()) else {
        return Ok(None);
    };
    let mut ty = root.clone();
    let mut parts = Vec::new();
    for field in path {
        let Some(fields) = ty.as_struct_fields_opt() else {
            return Ok(None);
        };
        let Some(child) = fields.field_by_index(field.0) else {
            return Ok(None);
        };
        parts.push(vortex_array::dtype::Field::Name(
            fields.names()[field.0].clone(),
        ));
        ty = child;
    }
    // Physical child statistics can include values masked by an ancestor.
    // path_stats rejects such paths, even for a required leaf.
    let Some((stats, dtype)) =
        VortexFileZoneSource::path_stats(stats, root, &FieldPath::from(parts))
    else {
        return Ok(None);
    };
    let exact = |stat: Stat| stats.get(&stat.aggregate_fn()?).as_exact();
    let Some(bounds) = VortexFileZoneSource::physical_column_stats(stats, dtype) else {
        return Ok(None);
    };
    let zone = Zone {
        min: bounds.min,
        upper: bounds.max.map(InclusiveUpper),
        null_count: bounds.null_count,
        nan_count: bounds.nan_count,
        min_exact: exact(Stat::Min).is_some(),
        max_exact: exact(Stat::Max).is_some(),
        // NaN options are equivalent for non-floats. The footer holds
        // finalized values, absent or null on overflow.
        sum: stats.iter().find_map(|entry| {
            let agg = entry.aggregate_fn();
            if dtype.is_float() || !(agg.is::<Sum>() || agg.is::<SumV2>()) {
                return None;
            }
            entry
                .value()
                .as_ref()
                .as_exact()
                .filter(|v| !v.is_null())
                .cloned()
        }),
        ..Zone::default()
    };
    let table = ZoneTable::from_zones(
        dtype.clone(),
        [file.footer.row_count()].into(),
        &[zone],
        &mut file.ctx(),
    )?;
    Ok(Some(table))
}

/// The first zone map of a zoned layout, which is the only one that files have. None if this
/// session cannot read it.
pub(crate) fn zones(file: &Arc<File>, layout: &LayoutRef) -> VortexResult<Option<Cell<ZoneTable>>> {
    let zoned = layout.as_::<Zoned>();
    let Some(map) = zoned.zone_maps().first() else {
        return Ok(None);
    };
    let (rows, dtype, aggregates) = (
        layout.row_count(),
        layout.dtype().clone(),
        Arc::clone(map.aggregate_fns()),
    );
    let (len, table) = (map.zone_len() as u64, child(layout, 1)?);
    if len == 0
        || aggregates.is_empty()
        || dtype.is_nested()
        || table.row_count() != rows.div_ceil(len)
    {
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
            upper: column(Stat::Max)?.map(InclusiveUpper),
            null_count: column(Stat::NullCount)?,
            nan_count: column(Stat::NaNCount)?,
            min_exact: Some(table.exact_min_bits(ctx)?.clone().into()),
            max_exact: Some(table.exact_max_bits(ctx)?.clone().into()),
            sum: sums(&stats, &aggregates, &dtype, ctx)?,
            distinct_count: None,
        };
        let row_ends = (1..=stats.len() as u64)
            .map(|zone| (zone * len).min(rows))
            .collect();
        ZoneTable::try_new(dtype.clone(), row_ends, columns, ctx)
    })
    .map(Some)
}

/// Zone maps store partials. Let SumV2 mask empty and overflowing
/// states before exposing the widened value. Legacy Sum overflows to null.
fn sums(
    stats: &StructArray,
    aggregates: &[AggregateFnRef],
    dtype: &DType,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    if dtype.is_float() {
        return Ok(None);
    }
    for agg in aggregates {
        if !(agg.is::<Sum>() || agg.is::<SumV2>()) {
            continue;
        }
        let Some(column) = stats.unmasked_field_by_name_opt(agg.to_string()) else {
            continue;
        };
        let array = if let Some(options) = agg.as_opt::<SumV2>() {
            let Some(result) = agg.return_dtype(dtype) else {
                continue;
            };
            let args = AggregateArgs {
                options,
                dtype,
                return_dtype: &result,
                partial_dtype: column.dtype(),
            };
            SumV2.finalize(args, column.clone())?
        } else {
            column.clone()
        };
        return Ok(Some(array.execute::<Canonical>(ctx)?.into_array()));
    }
    Ok(stats.unmasked_field_by_name_opt(Stat::Sum.name()).cloned())
}
