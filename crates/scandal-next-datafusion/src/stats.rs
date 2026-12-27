//! Planner statistics from evidence already present at open.

use arrow_schema::{Field, Schema};
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, ScalarValue, Statistics};
use scandal::operator::scan::Cardinality;
use scandal::plan::FieldOrdinal;
use scandal_datafusion::PushedPredicate;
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
        filters: &[PushedPredicate],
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
        let Some(columns) = &self.0.columns else {
            let live = self
                .0
                .plan
                .resident_rows(&self.0.session)
                .and_then(|n| usize::try_from(n).ok());
            stats.num_rows = match live {
                Some(n) if filters.is_empty() && !dynamic => {
                    Precision::Exact(n.min(limit.unwrap_or(n)))
                }
                Some(n) => Precision::Inexact(n.min(limit.unwrap_or(n))),
                None => Precision::Inexact(rows.min(limit.unwrap_or(rows))),
            };
            stats.calculate_total_byte_size(schema);
            return stats;
        };
        // The first lookup visits the footer under the catalog and
        // publishes its zones for both planning and execution.
        let column = |index: usize| {
            columns[index].get_or_init(|| {
                let field = self.0.schema.field(index);
                let mut ctx = self.0.session.create_execution_ctx();
                let mut stats = self.column(&self.0.plan, index, field, &mut ctx);
                if !field.is_nullable() {
                    stats.null_count = Precision::Exact(0);
                }
                stats
            })
        };
        let dtype = self.0.plan.dtype();
        let filtered = !filters.is_empty();
        // Selection precedes LIMIT. Price only predicates the host no
        // longer costs, including on fields absent from the projection.
        let estimate = Cardinality::Exact(rows as u64).filtered(
            dtype,
            filters
                .iter()
                .filter(|p| !p.has_residual())
                .map(PushedPredicate::expr),
            |field| {
                let Some(dtype) = dtype.as_struct_fields().field_by_index(field.0) else {
                    return Default::default();
                };
                column(field.0);
                let Some(table) = self
                    .0
                    .zones
                    .get(field.0)
                    .and_then(|zone| zone.get()?.resident())
                else {
                    return Default::default();
                };
                table.column_facts(&dtype, &mut self.0.session.create_execution_ctx())
            },
        );
        let count = usize::try_from(estimate.rows())
            .unwrap_or(rows)
            .min(limit.unwrap_or(rows));
        stats.num_rows = if filtered || dynamic {
            Precision::Inexact(count)
        } else {
            Precision::Exact(count)
        };
        stats.calculate_total_byte_size(schema);
        for (&index, out) in projection.iter().zip(&mut stats.column_statistics) {
            let column = column(index);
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
    use vortex_expr::{col, gt, lit};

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
        // A filter on a field omitted from the output must also see
        // the footer and publish it. All four rows lie above zero.
        let test = PushedPredicate::new(gt(col("k"), lit(0i64)), vec![FieldOrdinal(0)]);
        let estimate = table.statistics(&[], &Schema::empty(), &[test], false, None);
        assert_eq!(estimate.num_rows, Precision::Inexact(4));
        let stats = table.statistics(&[0], &table.0.schema, &[], false, None);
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

    #[tokio::test]
    async fn resident_delete_counts_supply_exact_unfiltered_table_rows() {
        use scandal::kernel::RowSet;
        use scandal_next::condition::{InclusiveUpper, Zone};
        use scandal_next::plan::{ColumnPlan, Evidence};
        use vortex_array::dtype::{DType, Nullability};

        let dir = tempdir().unwrap();
        let path = dir.path().join("deleted.parquet");
        let data = RecordBatch::try_from_iter([(
            "k",
            Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), data.schema(), None)
                .unwrap();
        writer.write(&data).unwrap();
        writer.close().unwrap();

        let mut table = NextTable::open([path]).await.unwrap();
        let io = table.files().io();
        let zone = Zone {
            min: Some(false.into()),
            upper: Some(InclusiveUpper(true.into())),
            min_exact: true,
            max_exact: true,
            null_count: Some(0),
            sum: Some(2u64.into()),
            ..Default::default()
        };
        let zt = ZoneTable::from_zones(
            DType::Bool(Nullability::NonNullable),
            [5].into(),
            &[zone],
            &mut table.0.session.create_execution_ctx(),
        )
        .unwrap();
        let flags = ColumnPlan::flags(5, Cell::ready(RowSet::from_indices(vec![1, 3]).unwrap()))
            .with_evidence(Evidence::zones(Cell::ready(zt)));
        {
            let inner = Arc::get_mut(&mut table.0).unwrap();
            inner.plan = Arc::new(Plan::deletes(Arc::clone(&inner.plan), Arc::new(flags)).unwrap());
            inner.columns = None;
        }

        let stats = table.statistics(&[], &Schema::empty(), &[], false, None);
        assert_eq!(stats.num_rows, Precision::Exact(3));
        let limited = table.statistics(&[], &Schema::empty(), &[], false, Some(2));
        assert_eq!(limited.num_rows, Precision::Exact(2));
        let test = PushedPredicate::new(gt(col("k"), lit(0i64)), vec![FieldOrdinal(0)]);
        let filtered = table.statistics(&[], &Schema::empty(), &[test], false, None);
        assert_eq!(filtered.num_rows, Precision::Inexact(3));
        assert_eq!(table.files().io(), io);
    }
}
