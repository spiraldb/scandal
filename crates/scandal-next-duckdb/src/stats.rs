//! Segment statistics as zone tables.

use std::sync::Arc;

use scandal_duckdb_format::{DuckDbColumnSegments, DuckDbStats};
use scandal_next::condition::{InclusiveUpper, Zone, ZoneTable};
use vortex_array::VortexSessionExecute;
use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use crate::column::overlapping;
use crate::table::Table;

/// Whole-table bounds from the directory, without opening any column.
pub(crate) fn catalog(table: &Table, column: usize, rows: u64) -> Option<ZoneTable> {
    let dtype = &table.meta.columns.get(column)?.vortex_dtype;
    let stats = table.statistics(column)?.table_zone(rows, dtype)?;
    let zone = Zone {
        min: stats.min,
        upper: stats.max.map(InclusiveUpper),
        null_count: stats.null_count,
        nan_count: stats.nan_count,
        ..Zone::default()
    };
    ZoneTable::from_zones(
        dtype.clone(),
        [rows].into(),
        &[zone],
        &mut table.session.create_execution_ctx(),
    )
    .ok()
}

/// One zone per data segment.
pub(crate) fn zones(
    table: &Table,
    column: usize,
    segments: &DuckDbColumnSegments,
) -> VortexResult<ZoneTable> {
    let dtype = &table.meta.columns[column].vortex_dtype;
    let mut row_ends = vec![];
    let mut zones = vec![];
    for data in segments.data.iter().filter(|data| data.tuple_count > 0) {
        let validity: Vec<_> = overlapping(&segments.validity, data)
            .map(|validity| validity.stats.clone())
            .collect();
        row_ends.push(data.row_start + data.tuple_count);
        zones.push(segment(&data.stats, &validity, data.tuple_count, dtype));
    }
    ZoneTable::from_zones(
        dtype.clone(),
        Arc::from(row_ends),
        &zones,
        &mut table.session.create_execution_ctx(),
    )
}

fn segment(data: &DuckDbStats, validity: &[DuckDbStats], rows: u64, dtype: &DType) -> Zone {
    // BaseStatistics distinguishes possible nulls from possible values.
    // StringStats keeps prefixes. Its adjusted upper bound need not occur.
    let Some(stats) = DuckDbStats::merge_row_group_zone_stats(
        std::slice::from_ref(data),
        validity,
        rows,
        dtype,
        false,
    ) else {
        return Zone::default();
    };
    Zone {
        min: stats.min,
        upper: stats.max.map(InclusiveUpper),
        null_count: stats.null_count,
        nan_count: stats.nan_count,
        min_exact: data.min_is_exact,
        max_exact: data.max_is_exact,
        ..Zone::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use scandal_duckdb_format::DuckDbStatValue;
    use vortex_array::dtype::{DType, Nullability, PType};

    #[test]
    fn segment_bounds_and_mixed_validity() {
        let data = DuckDbStats {
            has_null: true,
            has_no_null: true,
            distinct_count: 2,
            max_string_length: None,
            min_val: Some(DuckDbStatValue::I32(2)),
            max_val: Some(DuckDbStatValue::I32(5)),
            min_is_exact: true,
            max_is_exact: true,
        };
        let zone = segment(
            &data,
            &[],
            15,
            &DType::Primitive(PType::I32, Nullability::Nullable),
        );
        assert!(zone.min_exact && zone.max_exact);
        assert_eq!(zone.null_count, None);
        assert_eq!(zone.distinct_count, None);
    }
}
