//! Planner statistics from evidence already present at open.

use arrow_schema::{Field, Schema};
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, ScalarValue, Statistics};
use scandal::plan::FieldOrdinal;
use scandal_next::condition::ZoneTable;
use scandal_next::plan::{Cell, Plan, Shape};
use vortex_array::{ArrayRef, ExecutionCtx, VortexSessionExecute};
use vortex_arrow::ExecuteArrowExt;

use crate::NextTable;

impl NextTable {
    pub(crate) fn statistics(
        &self,
        projection: &[usize],
        schema: &Schema,
        filtered: bool,
        dynamic: bool,
        limit: Option<usize>,
    ) -> Statistics {
        let mut stats = Statistics::new_unknown(schema);
        // Directory addresses include holes. Their extent says nothing about cardinality.
        if self.0.files.len() > 1 {
            return stats;
        }
        let Ok(rows) = usize::try_from(self.0.plan.rows()) else {
            return stats;
        };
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
        let Some(columns) = &self.0.columns else {
            return stats;
        };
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
            *out = if filtered || dynamic || count < rows {
                column.clone().to_inexact()
            } else {
                column.clone()
            };
        }
        stats
    }

    fn column(
        &self,
        plan: &Plan,
        index: usize,
        field: &Field,
        ctx: &mut ExecutionCtx,
    ) -> ColumnStatistics {
        if let Some((_, table)) = plan.resident_zones(FieldOrdinal(index), &self.0.session) {
            if let Some(slot) = self.0.zones.get(index)
                && table.covers(self.0.plan.rows())
            {
                slot.get_or_init(|| Cell::ready((*table).clone()));
            }
            return Self::summarize(&table, field, ctx);
        }
        // Multiple files have a common concat above their individual footer evidence.
        let Shape::Concat { row_ends, .. } = plan.shape() else {
            return ColumnStatistics::new_unknown();
        };
        (0..row_ends.len())
            .map(|i| {
                plan.get(i).map_or_else(
                    |_| ColumnStatistics::new_unknown(),
                    |child| self.column(&child, index, field, ctx),
                )
            })
            .reduce(|mut a, b| {
                a.null_count = a.null_count.add(&b.null_count);
                a.min_value = a.min_value.min(&b.min_value);
                a.max_value = a.max_value.max(&b.max_value);
                a
            })
            .unwrap_or_else(ColumnStatistics::new_unknown)
    }

    fn summarize(table: &ZoneTable, field: &Field, ctx: &mut ExecutionCtx) -> ColumnStatistics {
        let mut stats = ColumnStatistics::new_unknown();
        if let Some(counts) = table.null_counts()
            && let Some(total) = counts.iter().try_fold(0_u64, |sum, &n| sum.checked_add(n?))
            && let Ok(n) = usize::try_from(total)
        {
            stats.null_count = Precision::Exact(n);
        }
        let Some((min, max)) = table.exact_bounds() else {
            return stats;
        };
        let field = field.clone().with_nullable(true);
        let mut bound = |array: &ArrayRef, lower: bool| {
            let array = array.clone().execute_arrow(Some(&field), ctx).ok()?;
            if array.data_type() != field.data_type() {
                return None;
            }
            let mut best = None;
            let mut start = 0;
            for (i, &end) in table.row_ends().iter().enumerate() {
                let rows = end - start;
                start = end;
                if array.is_null(i) {
                    if table.null_counts()?[i] == Some(rows) {
                        continue;
                    }
                    return None;
                }
                let value = ScalarValue::try_from_array(&array, i).ok()?;
                if best
                    .as_ref()
                    .is_none_or(|old| if lower { &value < old } else { &value > old })
                {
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch};
    use parquet::arrow::ArrowWriter;
    use tempfile::tempdir;

    use super::*;

    #[tokio::test]
    async fn planning_keeps_the_group_bounds_for_late_advice() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("keys.parquet");
        let data = RecordBatch::try_from_iter([(
            "k",
            Arc::new(Int64Array::from(vec![7, 1])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), data.schema(), None)
                .unwrap();
        writer.write(&data).unwrap();
        writer.flush().unwrap();
        writer.write(&data).unwrap();
        writer.close().unwrap();

        let table = NextTable::open([path]).await.unwrap();
        let io = table.files().io();
        let stats = table.statistics(&[0], &table.0.schema, false, false, None);
        assert_eq!(
            stats.column_statistics[0].min_value,
            Precision::Exact(ScalarValue::Int64(Some(1)))
        );
        let bounds = || {
            table
                .0
                .plan
                .resident_zones(FieldOrdinal(0), &table.0.session)
                .unwrap()
                .1
        };
        let first = bounds();
        assert_eq!(first.row_ends().as_ref(), &[2, 4]);
        assert!(Arc::ptr_eq(&first, &bounds()));
        assert_eq!(table.files().io(), io);
    }
}
