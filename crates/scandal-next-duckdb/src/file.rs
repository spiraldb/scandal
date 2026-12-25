//! Row groups and fields.

use std::sync::Arc;

use scandal_duckdb_format::{DuckDbColumnSegments, DuckDbSegmentDesc};
use scandal_next::plan::{Cell, Children, Evidence, Need, Plan, Step};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::column::Column;
use crate::stats;
use crate::table::Table;

/// The rows of a table.
pub(crate) fn plan(table: Arc<Table>) -> VortexResult<Arc<Plan>> {
    let (mut groups, mut row_ends, mut rows) = (vec![], vec![], 0);
    for (ordinal, group) in table.meta.row_groups.iter().enumerate().filter(|(_, group)| group.tuple_count > 0) {
        rows += group.tuple_count;
        row_ends.push(rows);
        groups.push(ordinal);
    }
    let dtype = table.meta.struct_dtype.clone();
    let groups = Children::new(move |group| row_group(&table, groups[group]).map(Arc::new));
    Ok(Arc::new(Plan::concat(dtype, row_ends.into(), groups)))
}

fn row_group(table: &Arc<Table>, ordinal: usize) -> VortexResult<Plan> {
    let meta = &table.meta.row_groups[ordinal];
    let read = move |table: &Table, store: &_| {
        let group = &table.meta.row_groups[ordinal];
        Ok((group.read_deletes(store)?, group.tuple_count.div_ceil(8) as usize))
    };
    let deletes = meta.delete_root().map(|root| table.metadata(root, read)).transpose()?;
    let owner = Arc::clone(table);
    let fields = Children::new(move |field| column(&owner, ordinal, field).map(Arc::new));
    Ok(Plan::structure(meta.tuple_count, table.meta.struct_dtype.clone(), fields, None, deletes))
}

/// One column of a row group. Statistics and segments come from the same metadata, which is parsed once.
fn column(table: &Arc<Table>, ordinal: usize, column: usize) -> VortexResult<Plan> {
    let group = &table.meta.row_groups[ordinal];
    let rows = group.tuple_count;
    let start = *group.column_pointers.get(column).ok_or_else(|| vortex_err!("DuckDB row group {ordinal} has no column {column}"))?;
    let segments = table.metadata(start, move |table, store| {
        let segments = table.meta.parse_column_segments(store, ordinal, column)?;
        let segments = segments.ok_or_else(|| vortex_err!("DuckDB column segments are cached elsewhere"))?;
        let weight = (segments.data.len() + segments.validity.len()) * size_of::<DuckDbSegmentDesc>();
        Ok((segments, weight))
    })?;
    let of = vec![Need::Value(segments.erase())];
    let owner = Arc::clone(table);
    let zones = Cell::new(of.clone(), move |inputs| {
        let segments = inputs.value::<Arc<DuckDbColumnSegments>>(0);
        let zones = stats::zones(&owner, column, &segments)?;
        Ok(Step::Ready(zones, segments.data.len() * 64))
    });
    let owner = Arc::clone(table);
    let refine = Cell::new(of, move |inputs| {
        let segments = inputs.value::<Arc<DuckDbColumnSegments>>(0);
        let covered: u64 = segments.data.iter().map(|segment| segment.tuple_count).sum();
        vortex_ensure!(covered == rows, "DuckDB segments hold {covered} rows, not {rows}");
        let weight = segments.data.len() * size_of::<Plan>();
        Ok(Step::Ready(Column::plan(&owner, column, &segments)?, weight))
    });
    let dtype = table.meta.columns[column].vortex_dtype.clone();
    Ok(Plan::unopened(rows, dtype, refine).holding(&segments).with_evidence(Evidence::zones(zones)))
}
