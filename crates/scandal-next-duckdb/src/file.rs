//! Row groups and fields.

use std::sync::{Arc, OnceLock};

use scandal::kernel::RowSet;
use scandal_duckdb_format::{DuckDbColumnSegments, DuckDbSegmentDesc};
use scandal_next::condition::ZoneTable;
use scandal_next::plan::{Cell, Children, Evidence, FieldPath, Need, Plan, Step};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::column::Column;
use crate::stats;
use crate::table::Table;

/// Cells must be the same on every visit, so what holds them is built once and kept.
pub(crate) struct File {
    table: Arc<Table>,
    /// Row groups that have rows.
    groups: Vec<Group>,
}

struct Group {
    ordinal: usize,
    rows: u64,
    deletes: Option<Cell<RowSet>>,
    fields: OnceLock<Box<[OnceLock<Field>]>>,
}

/// One column of a row group.
#[derive(Clone)]
struct Field {
    plan: Arc<Plan>,
    zones: Cell<ZoneTable>,
}

impl File {
    pub fn plan(table: Arc<Table>) -> VortexResult<Arc<Plan>> {
        let (mut groups, mut row_ends, mut rows) = (vec![], vec![], 0);
        for (ordinal, meta) in table.meta.row_groups.iter().enumerate().filter(|(_, group)| group.tuple_count > 0) {
            rows += meta.tuple_count;
            row_ends.push(rows);
            let read = move |table: &Table, store: &_| {
                let group = &table.meta.row_groups[ordinal];
                Ok((group.read_deletes(store)?, group.tuple_count.div_ceil(8) as usize))
            };
            let deletes = meta.delete_root().map(|root| table.metadata(root, read)).transpose()?;
            groups.push(Group { ordinal, rows: meta.tuple_count, deletes, fields: OnceLock::new() });
        }
        let dtype = table.meta.struct_dtype.clone();
        let file = Arc::new(File { table, groups });
        let groups = Children::new(move |group| Ok(file.group(group)));
        Ok(Arc::new(Plan::concat(dtype, row_ends.into(), groups)))
    }

    fn group(self: &Arc<Self>, at: usize) -> Arc<Plan> {
        let group = &self.groups[at];
        let (fields, zones) = (Arc::clone(self), Arc::clone(self));
        let fields = Children::new(move |field| Ok(fields.field(at, field)?.plan));
        let mut plan = Plan::structure(group.rows, self.table.meta.struct_dtype.clone(), fields);
        plan.deletes = group.deletes.clone();
        // Columns are flat, so only fields of the root have evidence. A corrupt column fails when it is read.
        let zones = move |path: &FieldPath| if let [field] = path { Some(zones.field(at, field.0).ok()?.zones) } else { None };
        Arc::new(plan.with_evidence(Evidence::Zones(Arc::new(zones))))
    }

    fn field(&self, group: usize, field: usize) -> VortexResult<Field> {
        let group = &self.groups[group];
        let fields = group.fields.get_or_init(|| self.table.meta.columns.iter().map(|_| OnceLock::new()).collect());
        let slot = fields.get(field).ok_or_else(|| vortex_err!("DuckDB table has no column {field}"))?;
        if let Some(field) = slot.get() {
            return Ok(field.clone());
        }
        let built = Field::try_new(&self.table, group, field)?;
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
        Ok(Self { plan: Arc::new(Plan::unopened(rows, dtype, refine)), zones })
    }
}
