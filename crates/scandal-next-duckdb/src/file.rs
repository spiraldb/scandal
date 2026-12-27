//! Row groups and fields.

use std::sync::Arc;

use scandal_duckdb_format::DuckDbSegmentDesc;
use scandal_next::plan::{Cell, Children, Evidence, Plan, Step};
use vortex_error::{VortexResult, vortex_err};

use crate::column::Column;
use crate::stats;
use crate::table::Table;

/// The rows of a table.
pub(crate) fn plan(table: Arc<Table>) -> VortexResult<Arc<Plan>> {
    let (mut groups, mut row_ends, mut rows) = (vec![], vec![], 0);
    for (ordinal, group) in table
        .meta
        .row_groups
        .iter()
        .enumerate()
        .filter(|(_, group)| group.tuple_count > 0)
    {
        rows += group.tuple_count;
        row_ends.push(rows);
        groups.push(ordinal);
    }
    let dtype = table.meta.struct_dtype.clone();
    let catalog = Arc::clone(&table);
    let evidence = Evidence::Zones(Arc::new(move |path| {
        let [field] = path else { return None };
        stats::catalog(&catalog, field.0, rows).map(Cell::ready)
    }));
    let owner = Arc::clone(&table);
    let groups = move |group| row_group(&owner, groups[group]).map(Arc::new);
    let plan = Plan::lazy(dtype, row_ends.into(), groups)?.with_evidence(evidence);
    Ok(Arc::new(table.blocks.holding(plan)))
}

fn row_group(table: &Arc<Table>, ordinal: usize) -> VortexResult<Plan> {
    let meta = &table.meta.row_groups[ordinal];
    let delete_bytes = usize::try_from(meta.tuple_count.div_ceil(8))?;
    let read = move |table: &Table, store: &_| {
        let group = &table.meta.row_groups[ordinal];
        Ok((group.read_deletes(store)?, delete_bytes))
    };
    let deletes = meta
        .delete_root()
        .map(|root| table.metadata(root, read))
        .transpose()?;
    let owner = Arc::clone(table);
    let fields = Children::new(move |field| column(&owner, ordinal, field).map(Arc::new));
    let group = Plan::group(meta.tuple_count, table.meta.struct_dtype.clone(), fields)?;
    match deletes {
        Some(set) => Plan::deleting(Arc::new(group), set),
        None => Ok(group),
    }
}

/// One column of a row group. Statistics and segments come from the same metadata, which is parsed once.
fn column(table: &Arc<Table>, ordinal: usize, column: usize) -> VortexResult<Plan<false>> {
    let group = &table.meta.row_groups[ordinal];
    let rows = group.tuple_count;
    let start = *group
        .column_pointers
        .get(column)
        .ok_or_else(|| vortex_err!("DuckDB row group {ordinal} has no column {column}"))?;
    let segments = table.metadata(start, move |table, store| {
        let segments = table.meta.parse_column_segments(store, ordinal, column)?;
        let segments =
            segments.ok_or_else(|| vortex_err!("DuckDB column segments are cached elsewhere"))?;
        let weight =
            (segments.data.len() + segments.validity.len()) * size_of::<DuckDbSegmentDesc>();
        Ok((segments, weight))
    })?;
    let owner = Arc::clone(table);
    let zones = Cell::read(segments.clone(), move |segments| {
        let zones = stats::zones(&owner, column, &segments)?;
        Ok(Step::Ready(zones, segments.data.len() * 64))
    });
    let owner = Arc::clone(table);
    // Once refinement has fetched the segments, a measure can use the
    // same statistics even if no predicate asked for them earlier.
    let evidence = Evidence::zones(zones.clone());
    let refine = Cell::read(segments.clone(), move |segments| {
        let weight = segments.data.len() * size_of::<Plan>();
        let plan = Column::plan(&owner, column, &segments)?.with_evidence(evidence.clone());
        Ok(Step::Ready(Arc::new(plan), weight))
    });
    let dtype = table.meta.columns[column].vortex_dtype.clone();
    Ok(Plan::unopened(rows, dtype, refine)
        .holding(&segments)
        .with_evidence(Evidence::zones(zones)))
}
