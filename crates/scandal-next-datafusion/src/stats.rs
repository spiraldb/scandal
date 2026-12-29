//! Planner statistics from evidence already present at open.

use crate::PushedPredicate;
use arrow_schema::{Field, Schema};
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, ScalarValue, Statistics};
use scandal_next::condition::ZoneTable;
use scandal_next::operator::scan::Cardinality;
use scandal_next::plan::FieldOrdinal;
use scandal_next::plan::{Plan, Shape};
use vortex_array::{ArrayRef, ExecutionCtx, VortexSessionExecute};
use vortex_arrow::ExecuteArrowExt;

use crate::NextTable;

fn precision(count: Cardinality) -> Precision<usize> {
    match usize::try_from(count.rows()) {
        Err(_) => Precision::Absent,
        Ok(n) => match count {
            Cardinality::Exact(_) => Precision::Exact(n),
            Cardinality::Estimate(_) => Precision::Inexact(n),
        },
    }
}

impl NextTable {
    pub(crate) fn scan_statistics(
        &self,
        projection: &[usize],
        schema: &Schema,
        filters: &[PushedPredicate],
        dynamic: bool,
        limit: Option<usize>,
    ) -> Statistics {
        let mut stats = Statistics::new_unknown(schema);
        let plan = &self.0.plan;
        // A deferred snapshot holds an empty schema plan until scan binding.
        if let Some(snapshot) = &self.0.snapshot {
            if let Some(count) = snapshot.table.count() {
                stats.num_rows = precision(count);
                stats.calculate_total_byte_size(schema);
            }
            return stats;
        }
        let input = plan.cardinality(&self.0.session);
        let live = input.and_then(Cardinality::exact_rows);
        // Publish resident footer zones for both planning and execution.
        let column = |index: usize| {
            self.0.columns[index].get_or_init(|| {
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
        let facts = |field: FieldOrdinal| {
            self.0.facts[field.0].get_or_init(|| {
                plan.column_facts(field, &mut self.0.session.create_execution_ctx())
            })
        };
        let estimate = input.map(|input| {
            input.estimate(
                dtype,
                filters
                    .iter()
                    .filter(|p| !p.has_residual())
                    .map(PushedPredicate::expr),
                |field| facts(field).clone(),
            )
        });
        if let Some(estimate) = &estimate {
            let rows = precision(estimate.cardinality());
            stats.num_rows = match rows {
                Precision::Exact(0) => Precision::Exact(0),
                _ if dynamic || filters.iter().any(PushedPredicate::has_residual) => {
                    rows.to_inexact()
                }
                _ => rows,
            };
            if let Some(limit) = limit {
                stats.num_rows = stats.num_rows.map(|n| n.min(limit));
            }
            stats.calculate_total_byte_size(schema);
        }
        let bound = plan.count(&self.0.session).physical;
        let selected =
            filtered || dynamic || live != Some(bound) || limit.is_some_and(|n| (n as u64) < bound);
        for (&index, out) in projection.iter().zip(&mut stats.column_statistics) {
            let mut stats = column(index).clone();
            let field = FieldOrdinal(index);
            if let Some(ndv) = estimate
                .as_ref()
                .and_then(|scan| scan.distinct(field, facts(field), limit.map(|n| n as u64)))
            {
                stats.distinct_count = precision(ndv);
            }
            *out = if selected { stats.to_inexact() } else { stats };
            if estimate
                .as_ref()
                .is_some_and(|scan| scan.rejects_null(field))
            {
                out.null_count = Precision::Exact(0);
            }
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
        if let Some(table) = plan.resident_zones(FieldOrdinal(index), &self.0.session) {
            let mut stats = Self::summarize(&table, field, ctx);
            // Without record counts an all-null partition spans holes.
            if !plan.is_dense()
                && plan.count(&self.0.session).physical == plan.rows()
                && stats.null_count != Precision::Exact(0)
            {
                stats.null_count = Precision::Absent;
            }
            return stats;
        }
        if !plan.is_dense() {
            return ColumnStatistics::new_unknown();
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

    pub(crate) fn summarize(
        table: &ZoneTable,
        field: &Field,
        ctx: &mut ExecutionCtx,
    ) -> ColumnStatistics {
        let mut stats = ColumnStatistics::new_unknown();
        if let Some(counts) = table.null_counts()
            && let Some(total) = counts.iter().try_fold(0_u64, |sum, &n| sum.checked_add(n?))
            && let Ok(n) = usize::try_from(total)
        {
            stats.null_count = Precision::Exact(n);
        }
        let Some((min, max)) = table.bounds() else {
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
        let precision: fn(ScalarValue) -> Precision<ScalarValue> = if table.exact_bounds().is_some()
        {
            Precision::Exact
        } else {
            Precision::Inexact
        };
        stats.min_value = bound(min, true).map_or(Precision::Absent, precision);
        stats.max_value = bound(max, false).map_or(Precision::Absent, precision);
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
    async fn only_owned_filters_prove_zero_nulls() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("nullable.parquet");
        let data = RecordBatch::try_from_iter([(
            "k",
            Arc::new(Int64Array::from(vec![Some(7), None])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), data.schema(), None)
                .unwrap();
        writer.write(&data).unwrap();
        writer.close().unwrap();
        let table = NextTable::open([path], scandal_next_formats::defaults())
            .await
            .unwrap();
        let nulls = |filters: &[PushedPredicate]| {
            table
                .scan_statistics(&[0], &table.0.schema, filters, false, None)
                .column_statistics[0]
                .null_count
        };
        let filter = PushedPredicate::new(gt(col("k"), lit(0i64)));
        assert_eq!(nulls(std::slice::from_ref(&filter)), Precision::Exact(0));
        assert_ne!(nulls(&[filter.with_residual()]), Precision::Exact(0));
        assert_eq!(nulls(&[]), Precision::Exact(1));
    }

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

        let table = NextTable::open([path], scandal_next_formats::defaults())
            .await
            .unwrap();
        let io = table.files().io();
        // A filter on a field omitted from the output must also see
        // the footer and publish it. All four rows lie above zero.
        let test = PushedPredicate::new(gt(col("k"), lit(0i64)));
        let estimate = table.scan_statistics(&[], &Schema::empty(), &[test], false, None);
        assert_eq!(estimate.num_rows, Precision::Inexact(4));
        let stats = table.scan_statistics(&[0], &table.0.schema, &[], false, None);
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
        };
        let first = bounds();
        assert_eq!(first.row_ends().as_ref(), &[2, 4]);
        assert!(Arc::ptr_eq(&first, &bounds()));
        assert_eq!(table.files().io(), io);
    }

    #[tokio::test]
    async fn resident_delete_counts_supply_exact_unfiltered_table_rows() {
        use scandal_next::condition::{InclusiveUpper, Zone};
        use scandal_next::kernel::RowSet;
        use scandal_next::plan::{Cell, ColumnPlan, Evidence};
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

        let mut table = NextTable::open([path], scandal_next_formats::defaults())
            .await
            .unwrap();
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
        }

        let stats = table.scan_statistics(&[], &Schema::empty(), &[], false, None);
        assert_eq!(stats.num_rows, Precision::Exact(3));
        let limited = table.scan_statistics(&[], &Schema::empty(), &[], false, Some(2));
        assert_eq!(limited.num_rows, Precision::Exact(2));
        let test = PushedPredicate::new(gt(col("k"), lit(0i64)));
        let filtered = table.scan_statistics(&[], &Schema::empty(), &[test], false, None);
        assert_eq!(filtered.num_rows, Precision::Inexact(3));
        assert_eq!(table.files().io(), io);
    }
}
