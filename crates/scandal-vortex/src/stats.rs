//! Statistics as zone tables.

use std::sync::Arc;

use scandal::condition::{Zone, ZoneTable};
use scandal::plan::Cell;
mod extract;
#[cfg(test)]
mod tests;
mod zone_table;
use vortex_array::aggregate_fn::fns::{sum::Sum, sum_v2::SumV2};
use vortex_array::aggregate_fn::{AggregateArgs, AggregateFnRef, AggregateFnVTable};
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::dtype::DType;
use vortex_array::stats::Stat;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_layout::LayoutRef;
use vortex_layout::layouts::zoned::Zoned;

use crate::column::{Column, child};
use crate::file::File;
use crate::flat;

/// The whole file as one zone.
pub(crate) fn file(
    file: &crate::footer::binding::Metadata,
    stats: &vortex_layout::layouts::file_stats::AggregateStats,
    dtype: &DType,
    field: Option<usize>,
) -> VortexResult<ZoneTable> {
    let Some(bounds) =
        extract::zone_stats_from_aggregate_stats(stats, dtype, file.footer.row_count())
    else {
        vortex_error::vortex_bail!("missing column statistics");
    };
    let estimated_distinct = field.and_then(|i| {
        Column::dictionary_entries(
            file.footer.layout(),
            i,
            bounds.null_count.is_some_and(|n| n > 0),
        )
    });
    let (sum, sum_skips_nans) = stats
        .iter()
        .find_map(|entry| {
            let skips = sum_skips_nans(entry.aggregate_fn(), dtype)?;
            let value = entry.value().as_ref().as_exact().filter(|v| !v.is_null())?;
            Some((Some(value.clone()), skips))
        })
        .unwrap_or_default();
    let zone = Zone {
        estimated_distinct,
        sum,
        sum_skips_nans,
        ..bounds
    };
    ZoneTable::from_zones(
        dtype.clone(),
        [file.footer.row_count()].into(),
        &[zone],
        &mut ExecutionCtx::new(file.session.clone()),
    )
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
        zone_table::decode(&stats, len, rows, dtype.clone(), &aggregates, ctx)
    })
}

fn sum_skips_nans(agg: &AggregateFnRef, dtype: &DType) -> Option<bool> {
    agg.as_opt::<Sum>()
        .or_else(|| agg.as_opt::<SumV2>())
        .map(|options| dtype.is_float() && options.skip_nans)
}

/// Zone maps store partials. Let SumV2 mask empty and overflowing
/// states before exposing the widened value. Legacy Sum overflows to null.
fn sums(
    stats: &StructArray,
    aggregates: &[AggregateFnRef],
    dtype: &DType,
    ctx: &mut ExecutionCtx,
) -> VortexResult<(Option<ArrayRef>, bool)> {
    for agg in aggregates {
        let Some(skips) = sum_skips_nans(agg, dtype) else {
            continue;
        };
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
        return Ok((Some(array.execute::<Canonical>(ctx)?.into_array()), skips));
    }
    // Legacy Stat::Sum always skips NaNs.
    let sum = stats.unmasked_field_by_name_opt(Stat::Sum.name()).cloned();
    let skips = sum.is_some() && dtype.is_float();
    Ok((sum, skips))
}
