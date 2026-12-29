//! Facts carried by the physical output, including intermediate states.
use super::*;
use datafusion::common::ColumnStatistics;

impl ScandalExec {
    pub(super) fn statistics_for_output(&self, args: &StatisticsArgs) -> Result<Arc<Statistics>> {
        let schema = self.schema();
        let mut output = Statistics::new_unknown(&schema);
        if let ScanEmit::Aggregate(agg) = &self.emit
            && !agg.streams_partials()
        {
            output.num_rows = Precision::Exact(args.partition().map_or(self.partitions(), |_| 1));
        } else if args.partition().is_none() || self.partitions() == 1 {
            // Each batch is assigned to the next polling partition.
            match &self.emit {
                ScanEmit::Columns => {
                    output = self.input_statistics(&self.schema);
                    if let Some(slot) = self.position_slot {
                        let mut pos = ColumnStatistics::new_unknown();
                        pos.null_count = Precision::Exact(0);
                        pos.distinct_count = output.num_rows;
                        output.column_statistics.insert(slot, pos);
                    }
                }
                ScanEmit::Project(p) => {
                    let projection = p.df_projection();
                    let input = self.input_statistics(&projection.input().schema());
                    return projection.statistics_from_inputs(&[Arc::new(input)], args);
                }
                ScanEmit::GroupBy(_) | ScanEmit::Unnest(_) => {
                    // Group keys can recur across partials and an unnest can
                    // repeat or remove a parent. Neither preserves row counts.
                    let slots = (0..schema.fields().len())
                        .filter_map(|i| self.parent_column(i).map(|c| (i, c)))
                        .collect::<Vec<_>>();
                    let columns = slots.iter().map(|&(_, c)| c).collect::<Vec<_>>();
                    let input_schema = self.table.0.schema.project(&columns)?;
                    let input = self.table.scan_statistics(
                        &columns,
                        &input_schema,
                        &self.filters,
                        !self.dynamic.is_empty(),
                        None,
                    );
                    if input.num_rows == Precision::Exact(0) {
                        output.num_rows = Precision::Exact(0);
                    }
                    for ((slot, _), column) in slots.into_iter().zip(input.column_statistics) {
                        let non_null = column.null_count == Precision::Exact(0);
                        let mut col = column.to_inexact();
                        col.null_count = if non_null {
                            Precision::Exact(0)
                        } else {
                            Precision::Absent
                        };
                        col.sum_value = Precision::Absent;
                        output.column_statistics[slot] = col;
                    }
                }
                ScanEmit::Aggregate(_) => {}
            }
        }
        output.calculate_total_byte_size(&schema);
        Ok(Arc::new(output))
    }

    fn input_statistics(&self, schema: &SchemaRef) -> Statistics {
        let cap = self
            .top_n
            .as_ref()
            .filter(|top| top.complete)
            .map(|top| usize::try_from(top.limit).unwrap_or(usize::MAX))
            .or(self.limit);
        let mut stats = self.table.scan_statistics(
            &self.projection,
            schema,
            &self.filters,
            !self.dynamic.is_empty(),
            cap.map(|n| n.saturating_add(self.skip)),
        );
        if self.skip > 0 {
            stats.num_rows = stats.num_rows.map(|n| n.saturating_sub(self.skip));
        }
        if let Some(ids) = &self.addresses {
            let plan = &self.table.0.plan;
            let ids = ids.intersect(&RowSet::from_range(0..plan.rows()));
            let n = usize::try_from(ids.len())
                .unwrap_or(usize::MAX)
                .min(cap.unwrap_or(usize::MAX));
            stats.num_rows = if n == 0 || stats.num_rows == Precision::Exact(0) {
                Precision::Exact(0)
            } else if self.filters.is_empty()
                && self.dynamic.is_empty()
                && ids
                    .bounds()
                    .zip(plan.dense_prefix())
                    .is_some_and(|(bounds, end)| bounds.end <= end)
            {
                Precision::Exact(n)
            } else {
                Precision::Inexact(stats.num_rows.get_value().copied().unwrap_or(n).min(n))
            };
        }
        if self.skip != 0 || self.addresses.is_some() || self.top_n.is_some() {
            if self.top_n.as_ref().is_some_and(|top| !top.complete) {
                stats.num_rows = stats.num_rows.to_inexact();
            }
            for col in &mut stats.column_statistics {
                let non_null = col.null_count == Precision::Exact(0);
                *col = col.clone().to_inexact();
                if non_null {
                    col.null_count = Precision::Exact(0);
                }
            }
            stats.calculate_total_byte_size(schema);
        }
        stats
    }
}
