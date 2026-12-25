//! Row groups and fields.

use std::sync::{Arc, OnceLock};

use scandal_duckdb_format::{DuckDbColumnSegments, DuckDbSegmentDesc};
use scandal_next::condition::ZoneTable;
use scandal_next::plan::{Cell, Children, Evidence, FieldPath, Need, Plan, Step};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::column::Column;
use crate::stats;
use crate::table::Table;

/// A row group. Evidence and descent take their fields from here, so that they share their cells.
struct Group {
    table: Arc<Table>,
    ordinal: usize,
    rows: u64,
    fields: Box<[OnceLock<Field>]>,
}

/// One column of a row group.
#[derive(Clone)]
struct Field {
    plan: Arc<Plan>,
    zones: Cell<ZoneTable>,
}

/// The rows of a table.
pub(crate) fn plan(table: Arc<Table>) -> VortexResult<Arc<Plan>> {
    let (mut groups, mut row_ends, mut rows) = (vec![], vec![], 0);
    for (ordinal, group) in table.meta.row_groups.iter().enumerate().filter(|(_, group)| group.tuple_count > 0) {
        rows += group.tuple_count;
        row_ends.push(rows);
        groups.push(ordinal);
    }
    let dtype = table.meta.struct_dtype.clone();
    let groups = Children::new(move |group| Group::plan(&table, groups[group]).map(Arc::new));
    Ok(Arc::new(Plan::concat(dtype, row_ends.into(), groups)))
}

impl Group {
    fn plan(table: &Arc<Table>, ordinal: usize) -> VortexResult<Plan> {
        let meta = &table.meta.row_groups[ordinal];
        let read = move |table: &Table, store: &_| {
            let group = &table.meta.row_groups[ordinal];
            Ok((group.read_deletes(store)?, group.tuple_count.div_ceil(8) as usize))
        };
        let deletes = meta.delete_root().map(|root| table.metadata(root, read)).transpose()?;
        let fields = table.meta.columns.iter().map(|_| OnceLock::new()).collect();
        let group = Arc::new(Self { table: Arc::clone(table), ordinal, rows: meta.tuple_count, fields });
        let zones = Arc::clone(&group);
        let fields = Children::new(move |field| Ok(group.field(field)?.plan));
        // Columns are flat, so only fields of the root have evidence. A corrupt column fails when it is read.
        let zones = move |path: &FieldPath| if let [field] = path { Some(zones.field(field.0).ok()?.zones) } else { None };
        let plan = Plan::structure_with_deletes(meta.tuple_count, table.meta.struct_dtype.clone(), fields, deletes);
        Ok(plan.with_evidence(Evidence::Zones(Arc::new(zones))))
    }

    fn field(&self, field: usize) -> VortexResult<Field> {
        let slot = self.fields.get(field).ok_or_else(|| vortex_err!("DuckDB table has no column {field}"))?;
        if let Some(field) = slot.get() {
            return Ok(field.clone());
        }
        let built = Field::try_new(&self.table, self, field)?;
        // Whoever was first wins, so that everybody sees the same cells.
        Ok(slot.get_or_init(|| built).clone())
    }
}

impl Field {
    /// Statistics and segments come from the same metadata, which is parsed once.
    fn try_new(table: &Arc<Table>, group: &Group, column: usize) -> VortexResult<Self> {
        let (ordinal, rows) = (group.ordinal, group.rows);
        let pointers = &table.meta.row_groups[ordinal].column_pointers;
        let start = *pointers.get(column).ok_or_else(|| vortex_err!("DuckDB row group {ordinal} has no column {column}"))?;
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
        Ok(Self { plan: Arc::new(Plan::unopened(rows, dtype, refine).holding(&segments)), zones })
    }
}
