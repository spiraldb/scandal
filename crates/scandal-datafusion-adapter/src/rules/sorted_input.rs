//! Recognize sorts that a single globally ordered scan or probe can replace.

use std::any::Any;
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::buffer::BufferExec;
#[expect(deprecated, reason = "DF56 still supports plans with this operator")]
use datafusion::physical_plan::coalesce_batches::CoalesceBatchesExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;

use crate::exec::ScandalExec;

type Plan = Arc<dyn ExecutionPlan>;

pub(super) struct SortedInput<'a> {
    pub sort: &'a SortExec,
    pub fetch: Option<usize>,
    pub scan: &'a ScandalExec,
    /// Operators to rebuild above the replacement scan, in execution order.
    pub steps: Vec<&'a Plan>,
    outer_projection: Option<&'a ProjectionExec>,
}

impl<'a> SortedInput<'a> {
    #[expect(deprecated, reason = "DF56 still supports plans with this operator")]
    pub fn recognize(node: &'a Plan) -> Option<Self> {
        // DF's plan downcast delegates through wrappers. Only peel the
        // concrete operators we know how to remove or rebuild.
        let merge = exact(node).downcast_ref::<SortPreservingMergeExec>();
        let mut input = node;
        let mut outer_projection = None;
        if let Some(merge) = merge {
            input = peel(merge.input());
            if let Some(projection) = exact(input).downcast_ref::<ProjectionExec>() {
                outer_projection = Some(projection);
                input = peel(projection.input());
            }
        }
        let sort = exact(input).downcast_ref::<SortExec>()?;
        if !super::has_global_sort_prefix(sort, merge) {
            return None;
        }
        let fetch = sort
            .fetch()
            .into_iter()
            .chain(merge.and_then(SortPreservingMergeExec::fetch))
            .min();

        let mut steps = Vec::new();
        input = peel(sort.input());
        // Even a fetch fused into a filter or coalescer fixes the input
        // prefix before sorting. Neither rewrite preserves that prefix.
        while input.fetch().is_none() {
            if let Some(scan) = exact(input).downcast_ref::<ScandalExec>() {
                // A shared scan budget is invisible to DF's per-partition fetch.
                if scan.limit().is_some() {
                    return None;
                }
                steps.reverse();
                return Some(Self {
                    sort,
                    fetch,
                    scan,
                    steps,
                    outer_projection,
                });
            }
            if exact(input).is::<ProjectionExec>()
                || exact(input).is::<FilterExec>()
                || exact(input).is::<CoalesceBatchesExec>()
            {
                steps.push(input);
            } else if let Some(repartition) = exact(input).downcast_ref::<RepartitionExec>() {
                if matches!(repartition.partitioning(), Partitioning::Hash(_, _)) {
                    return None;
                }
            } else if !exact(input).is::<CoalescePartitionsExec>() {
                return None;
            }
            input = peel(input.children().into_iter().next()?);
        }
        None
    }

    pub fn project(&self, input: Plan) -> Result<Plan> {
        match self.outer_projection {
            Some(proj) => Ok(Arc::new(ProjectionExec::try_new(
                proj.expr().to_vec(),
                input,
            )?)),
            None => Ok(input),
        }
    }
}

fn exact(input: &Plan) -> &dyn Any {
    input.as_ref()
}

fn peel(mut input: &Plan) -> &Plan {
    loop {
        if let Some(coop) = exact(input).downcast_ref::<CooperativeExec>() {
            input = coop.input();
        } else if let Some(buffer) = exact(input).downcast_ref::<BufferExec>() {
            input = buffer.input();
        } else {
            return input;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::catalog::TableProvider;
    use datafusion::common::config::ConfigOptions;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, DynamicFilterPhysicalExpr, col, lit};
    use datafusion::physical_expr::projection::ProjectionExpr;
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_plan::collect;
    use datafusion::physical_plan::filter::FilterExecBuilder;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use parquet::arrow::ArrowWriter;

    use super::{
        BufferExec, CoalescePartitionsExec, Partitioning, Plan, ProjectionExec, RepartitionExec,
        SortExec, SortPreservingMergeExec, SortedInput,
    };
    use crate::{
        ScandalExec, ScandalTableConfig, ScandalTableProvider, TopKLateMaterializeProbeRule,
        ZonemapSortEliminationRule,
    };

    enum Columns {
        Original,
        Swapped,
        TextKey,
        NullableKey,
    }

    async fn table(
        columns: Columns,
        files: usize,
    ) -> Result<ScandalTableProvider, Box<dyn std::error::Error>> {
        let store = Arc::new(InMemory::new());
        let mut bytes = Vec::new();
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(1..=16_384)) as arrow_array::ArrayRef,
            ),
            (
                "payload",
                Arc::new(Int64Array::from_iter_values(
                    (1..=16_384).map(|id| if id == 16_384 { 0 } else { id * 10 }),
                )),
            ),
        ])?;
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None)?;
        for row in [0, 8192] {
            writer.write(&batch.slice(row, 8192))?;
            writer.flush()?;
        }
        writer.close()?;
        let mut paths = Vec::new();
        for i in 0..files {
            let path = Path::from(format!("data-{i}.parquet"));
            store.put(&path, bytes.clone().into()).await?;
            paths.push(path);
        }
        let mut config = ScandalTableConfig::default().with_target_morsel_rows(8192);
        match columns {
            Columns::Original => {}
            Columns::Swapped => config = config.with_arrow_schema(batch.project(&[1, 0])?.schema()),
            Columns::TextKey | Columns::NullableKey => {
                config = config.with_arrow_schema(Arc::new(Schema::new(vec![
                    Field::new(
                        "id",
                        if matches!(columns, Columns::TextKey) {
                            DataType::Utf8
                        } else {
                            DataType::Int64
                        },
                        true,
                    ),
                    Field::new("payload", DataType::Int64, false),
                ])))
            }
        }
        let provider = ScandalTableProvider::try_from_object_store(
            Arc::new(scandal_parquet::ParquetFormat::new(
                scandal_parquet::ParquetSession::new(),
            )),
            store,
            paths,
            config,
        )
        .await?;
        Ok(provider)
    }

    async fn ids(plan: Plan, ctx: &SessionContext) -> Result<Vec<i64>, Box<dyn std::error::Error>> {
        let mut ids = Vec::new();
        for batch in collect(plan, ctx.task_ctx()).await? {
            let values = batch
                .column_by_name("id")
                .ok_or("missing id")?
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("expected Int64")?;
            ids.extend_from_slice(values.values());
        }
        Ok(ids)
    }

    #[tokio::test]
    async fn projected_scan_keeps_the_live_filter_on_its_original_field()
    -> Result<(), Box<dyn std::error::Error>> {
        let provider = table(Columns::Original, 1).await?;
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        let plan = provider.scan(&ctx.state(), None, &[], None).await?;
        let scan = plan.downcast_ref::<ScandalExec>().ok_or("expected scan")?;
        let id = col("id", &plan.schema())?;
        let dynamic = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&id)],
            Arc::new(BinaryExpr::new(id, Operator::Lt, lit(3_i64))),
        ));
        let filtered = scan.clone_with_table_filters(vec![], vec![dynamic]);
        let reordered = filtered.clone_with_projection_and_row_address(vec![1, 0], true)?;
        let mut rows = ids(Arc::new(reordered), &ctx).await?;
        rows.sort_unstable();
        assert_eq!(rows, [1, 2]);
        Ok(())
    }

    #[tokio::test]
    async fn physical_key_order_cannot_certify_another_column()
    -> Result<(), Box<dyn std::error::Error>> {
        let provider = table(Columns::Swapped, 1).await?;
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        let plan = provider.scan(&ctx.state(), None, &[], None).await?;
        let key = col("payload", &plan.schema())?;
        let order = LexOrdering::new([PhysicalSortExpr::new_default(key)]).ok_or("missing key")?;
        let sort = Arc::new(SortExec::new(order, plan).with_fetch(Some(1)));
        let optimized =
            ZonemapSortEliminationRule::new().optimize(sort, &ConfigOptions::default())?;
        assert_eq!(ids(optimized, &ctx).await?, [16_384]);
        Ok(())
    }

    #[tokio::test]
    async fn directory_proves_sort_order_in_the_declared_schema()
    -> Result<(), Box<dyn std::error::Error>> {
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        assert!(table(Columns::TextKey, 2).await.is_err());
        for columns in [Columns::Swapped, Columns::NullableKey] {
            let provider = table(columns, 2).await?;
            let plan = provider.scan(&ctx.state(), None, &[], None).await?;
            let key = col(plan.schema().field(0).name(), &plan.schema())?;
            let order =
                LexOrdering::new([PhysicalSortExpr::new_default(key)]).ok_or("missing key")?;
            let sort = Arc::new(SortExec::new(order, plan).with_fetch(Some(1)));
            let optimized =
                ZonemapSortEliminationRule::new().optimize(sort, &ConfigOptions::default())?;
            assert!(optimized.is::<SortExec>());
        }
        Ok(())
    }

    #[tokio::test]
    async fn only_global_prefixes_can_replace_partition_sorts()
    -> Result<(), Box<dyn std::error::Error>> {
        let provider = table(Columns::Original, 1).await?;
        let ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .with_target_partitions(2)
                .with_batch_size(8192),
        );
        let scan = provider.scan(&ctx.state(), None, &[], None).await?;
        let id = col("id", &scan.schema())?;
        let ordering = LexOrdering::new([PhysicalSortExpr::new_default(Arc::clone(&id)).desc()])
            .ok_or("missing sort key")?;
        let local = |source: Plan, fetch| -> Plan {
            Arc::new(
                SortExec::new(ordering.clone(), source)
                    .with_preserve_partitioning(true)
                    .with_fetch(fetch),
            )
        };
        let merge = |source: Plan, fetch| -> Plan {
            Arc::new(SortPreservingMergeExec::new(ordering.clone(), source).with_fetch(fetch))
        };
        let sorted = local(Arc::clone(&scan), Some(2));
        assert!(SortedInput::recognize(&sorted).is_none());
        let probe = TopKLateMaterializeProbeRule::new().with_min_payload_cols(1);
        let eliminate = ZonemapSortEliminationRule::new();
        let rules: [&dyn PhysicalOptimizerRule; 2] = [&probe, &eliminate];
        for (global, keep_merge) in [
            (None, true),
            (Some(3), true),
            (Some(2), false),
            (Some(1), false),
        ] {
            for rule in rules {
                // One full 8,192-row output batch per group avoids host coalescing.
                let single_ctx =
                    SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
                let single = provider.scan(&single_ctx.state(), None, &[], None).await?;
                let distributed =
                    RepartitionExec::try_new(single, Partitioning::RoundRobinBatch(2))?;
                // DataFusion shares a TopK threshold across partitions. Keep
                // just the largest qualifying key in the second group. Only
                // the first group fills its heap, and its threshold always
                // admits that key, regardless of which group runs first.
                let predicate = Arc::new(BinaryExpr::new(
                    Arc::clone(&id),
                    Operator::LtEq,
                    lit(8193_i64),
                ));
                let filtered = FilterExecBuilder::new(predicate, Arc::new(distributed)).build()?;
                let sorted = local(Arc::new(filtered), Some(2));
                let projection =
                    ProjectionExec::try_new([ProjectionExpr::new(Arc::clone(&id), "id")], sorted)?;
                let projected: Plan = Arc::new(BufferExec::new(Arc::new(projection), 2));
                let plan = merge(Arc::clone(&projected), global);
                let result = rule.optimize(plan, &ConfigOptions::default())?;
                assert_eq!(
                    result.is::<SortPreservingMergeExec>(),
                    keep_merge,
                    "{rule:?} {global:?}"
                );
                assert_eq!(result.schema(), projected.schema());
                let expected = &[8193, 8192, 8191][..global.unwrap_or(3)];
                assert_eq!(ids(result, &ctx).await?, expected, "{rule:?} {global:?}");
            }
        }
        let single: Plan = Arc::new(CoalescePartitionsExec::new(Arc::clone(&scan)));
        let plan = merge(local(single, Some(2)), Some(3));
        assert_eq!(
            SortedInput::recognize(&plan)
                .ok_or("single partition")?
                .fetch,
            Some(2)
        );
        let plan = merge(local(Arc::clone(&scan), None), Some(3));
        assert_eq!(
            SortedInput::recognize(&plan)
                .ok_or("uncapped local sort")?
                .fetch,
            Some(3)
        );

        let limited = provider.scan(&ctx.state(), None, &[], Some(1)).await?;
        assert_eq!(limited.fetch(), None);
        let filter = FilterExecBuilder::new(lit(true), Arc::clone(&scan))
            .with_fetch(Some(1))
            .build()?;
        let coalesce = CoalescePartitionsExec::new(scan).with_fetch(Some(1));
        for source in [limited, Arc::new(filter), Arc::new(coalesce)] {
            for rule in rules {
                let plan = merge(local(Arc::clone(&source), Some(2)), Some(2));
                let result = rule.optimize(plan, &ConfigOptions::default())?;
                assert!(result.is::<SortPreservingMergeExec>(), "{rule:?}");
                assert!(result.children()[0].is::<SortExec>(), "{rule:?}");
            }
        }
        Ok(())
    }
}
