//! Planner statistics from evidence already present at open.

use arrow_schema::{Field, Schema};
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, ScalarValue, Statistics};
use scandal::plan::FieldOrdinal;
use scandal_next::condition::ZoneTable;
use scandal_next::plan::{Evidence, Plan, Shape};
use scandal_next::scan::{Config, Progress, Scan};
use vortex_array::{ArrayRef, ExecutionCtx, VortexSessionExecute};
use vortex_arrow::ExecuteArrowExt;

use crate::NextTable;

impl NextTable {
    /// Counts above a struct may include holes. Stop before visiting any columns.
    pub(crate) fn dense(plan: &Plan) -> bool {
        match plan.shape() {
            Shape::Struct { deletes: None, validity: None, .. } => true,
            Shape::Concat { row_ends, .. } => {
                (0..row_ends.len()).all(|i| plan.get(i).is_ok_and(|child| Self::dense(&child)))
            }
            _ => false,
        }
    }

    pub(crate) fn statistics(&self, projection: &[usize], schema: &Schema, filtered: bool, dynamic: bool, limit: Option<usize>) -> Statistics {
        let mut stats = Statistics::new_unknown(schema);
        let Ok(rows) = usize::try_from(self.0.plan.rows()) else { return stats };
        let count = limit.map_or(rows, |n| n.min(rows));
        // Preserve DataFusion's estimate for a filter it cannot analyze.
        stats.num_rows = if filtered {
            Precision::Inexact(count.div_ceil(5))
        } else if dynamic || self.0.columns.is_none() {
            Precision::Inexact(count)
        } else {
            Precision::Exact(count)
        };
        stats.calculate_total_byte_size(schema);
        let Some(columns) = &self.0.columns else { return stats };
        for (&index, out) in projection.iter().zip(&mut stats.column_statistics) {
            let column = columns[index].get_or_init(|| {
                let field = self.0.schema.field(index);
                let mut ctx = self.0.session.create_execution_ctx();
                let mut stats = self.column(&self.0.plan, index, field, &mut ctx);
                if !field.is_nullable() {
                    stats.null_count = Precision::Exact(0);
                }
                stats
            });
            *out = if filtered || dynamic || count < rows { column.clone().to_inexact() } else { column.clone() };
        }
        stats
    }

    fn column(&self, plan: &Plan, index: usize, field: &Field, ctx: &mut ExecutionCtx) -> ColumnStatistics {
        for evidence in plan.evidence() {
            let Evidence::Zones(get) = evidence else { continue };
            let Some(cell) = get(&[FieldOrdinal(index)]) else { continue };
            // The planner can pay for a conversion of resident metadata, never a read.
            let scan = Scan::load(&cell, Config::new(self.0.session.clone()));
            let mut worker = scan.worker();
            while let Ok(Progress::Continue) = worker.step(|| 0, 0) {}
            let Some(table) = scan.value(&cell) else { continue };
            if table.covers(plan.rows()) {
                return Self::summarize(&table, field, ctx);
            }
        }
        // Multiple files have a common concat above their individual footer evidence.
        let Shape::Concat { row_ends, .. } = plan.shape() else { return ColumnStatistics::new_unknown() };
        (0..row_ends.len()).map(|i| {
            plan.get(i).map_or_else(|_| ColumnStatistics::new_unknown(), |child| self.column(&child, index, field, ctx))
        }).reduce(|mut a, b| {
            a.null_count = a.null_count.add(&b.null_count);
            a.min_value = a.min_value.min(&b.min_value);
            a.max_value = a.max_value.max(&b.max_value);
            a
        }).unwrap_or_else(ColumnStatistics::new_unknown)
    }

    fn summarize(table: &ZoneTable, field: &Field, ctx: &mut ExecutionCtx) -> ColumnStatistics {
        let mut stats = ColumnStatistics::new_unknown();
        if let Some(counts) = table.null_counts()
            && let Some(total) = counts.iter().try_fold(0_u64, |sum, &n| sum.checked_add(n?))
            && let Ok(n) = usize::try_from(total)
        {
            stats.null_count = Precision::Exact(n);
        }
        let Some((min, max)) = table.exact_bounds() else { return stats };
        let field = field.clone().with_nullable(true);
        let mut bound = |array: &ArrayRef, lower: bool| {
            let array = array.clone().execute_arrow(Some(&field), ctx).ok()?;
            if array.data_type() != field.data_type() { return None }
            let mut best = None;
            let mut start = 0;
            for (i, &end) in table.row_ends().iter().enumerate() {
                let rows = end - start;
                start = end;
                if array.is_null(i) {
                    if table.null_counts()?[i] == Some(rows) { continue }
                    return None;
                }
                let value = ScalarValue::try_from_array(&array, i).ok()?;
                if best.as_ref().is_none_or(|old| if lower { &value < old } else { &value > old }) {
                    best = Some(value);
                }
            }
            // ZoneTable normalizes signed zeros outwards for pruning.
            match best {
                Some(ScalarValue::Float16(Some(x))) if x.to_f32() == 0. => None,
                Some(ScalarValue::Float32(Some(0.)) | ScalarValue::Float64(Some(0.))) => None,
                other => other,
            }
        };
        stats.min_value = bound(min, true).map_or(Precision::Absent, Precision::Exact);
        stats.max_value = bound(max, false).map_or(Precision::Absent, Precision::Exact);
        stats
    }
}
