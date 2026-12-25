//! Segment statistics as zone tables.

use std::sync::Arc;

use scandal_duckdb_format::{DuckDbColumnSegments, DuckDbStats};
use scandal_next::condition::{InclusiveUpper, Zone, ZoneTable};
use vortex_array::VortexSessionExecute;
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
    };
    ZoneTable::from_zones(dtype.clone(), [rows].into(), &[zone], &mut table.session.create_execution_ctx()).ok()
}

/// One zone per data segment.
pub(crate) fn zones(table: &Table, column: usize, segments: &DuckDbColumnSegments) -> VortexResult<ZoneTable> {
    let dtype = &table.meta.columns[column].vortex_dtype;
    let mut row_ends = vec![];
    let mut zones = vec![];
    for data in segments.data.iter().filter(|data| data.tuple_count > 0) {
        let validity: Vec<_> = overlapping(&segments.validity, data).map(|validity| validity.stats.clone()).collect();
        let stats = DuckDbStats::merge_row_group_zone_stats(
            std::slice::from_ref(&data.stats),
            &validity,
            data.tuple_count,
            dtype,
            false,
        );
        row_ends.push(data.row_start + data.tuple_count);
        zones.push(stats.map_or_else(Zone::default, |stats| Zone {
            min: stats.min,
            upper: stats.max.map(InclusiveUpper),
            null_count: stats.null_count,
            nan_count: stats.nan_count,
        }));
    }
    ZoneTable::from_zones(dtype.clone(), Arc::from(row_ends), &zones, &mut table.session.create_execution_ctx())
}
