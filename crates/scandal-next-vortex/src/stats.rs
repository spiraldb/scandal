//! Statistics as zone tables.

use std::sync::Arc;

use scandal_next::condition::{InclusiveUpper, Zone, ZoneColumns, ZoneTable};
use scandal_next::plan::Cell;
mod extract;
mod zone_table;
#[cfg(test)]
mod tests;
use scandal_next::compile::ZoneStats;
use vortex_array::aggregate_fn::fns::{sum::Sum, sum_v2::SumV2};
use vortex_array::aggregate_fn::{AggregateArgs, AggregateFnRef, AggregateFnVTable};
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::dtype::DType;
use vortex_array::stats::Stat;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_layout::LayoutRef;
use vortex_layout::layouts::file_stats::AggregateStats;
use vortex_layout::layouts::zoned::Zoned;
use zone_table::VortexZoneTable;

use crate::column::{Column, child};
use crate::file::File;
use crate::flat;

/// The whole file as one zone.
pub(crate) fn file(
    file: &File,
    stats: &vortex_layout::layouts::file_stats::AggregateStats,
    dtype: &DType,
    field: Option<usize>,
) -> VortexResult<ZoneTable> {
    let exact = |stat: Stat| stats.get(&stat.aggregate_fn()?).as_exact();
    let Some(bounds) = physical_column_stats(stats, dtype) else {
        vortex_error::vortex_bail!("missing column statistics");
    };
    let estimated_distinct = field.and_then(|i| {
        Column::dictionary_entries(
            file.footer.layout(),
            i,
            bounds.null_count.is_some_and(|n| n > 0),
        )
    });
    let zone = Zone {
        estimated_distinct,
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
    ZoneTable::from_zones(
        dtype.clone(),
        [file.footer.row_count()].into(),
        &[zone],
        &mut file.ctx(),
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
        let table = VortexZoneTable::new(&stats, len, rows, dtype.clone(), Arc::clone(&aggregates));
        let mut column = |stat: Stat| table.proof_column(stat, ctx);
        let columns = ZoneColumns {
            min: column(Stat::Min)?,
            upper: column(Stat::Max)?.map(InclusiveUpper),
            null_count: column(Stat::NullCount)?,
            nan_count: column(Stat::NaNCount)?,
            min_exact: Some(table.exact_min_bits(ctx)?.clone().into()),
            max_exact: Some(table.exact_max_bits(ctx)?.clone().into()),
            sum: sums(&stats, &aggregates, &dtype, ctx)?,
            distinct_count: None,
            estimated_distinct: None,
        };
        let row_ends = (1..=stats.len() as u64)
            .map(|zone| (zone * len).min(rows))
            .collect();
        ZoneTable::try_new(dtype.clone(), row_ends, columns, ctx)
    })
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
/// The same sanitized physical column is used for pruning, ranking and
/// exact aggregate fallback. A non-nullable column needs no stored count.
fn physical_column_stats(stats: &AggregateStats, dtype: &DType) -> Option<ZoneStats> {
    let mut facts = extract::zone_stats_from_aggregate_stats(stats, dtype)?;
    if !dtype.is_nullable() {
        facts.null_count = Some(0);
    }
    Some(facts)
}
