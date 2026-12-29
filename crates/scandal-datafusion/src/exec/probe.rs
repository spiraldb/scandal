//! HashJoin opens both children before it polls the build. Opening a
//! coalescer starts its input tasks, even through a repartition and a
//! nested join. Start the probe on demand so those scans see the build.
use super::*;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::ChildrenPropertiesMode;
use datafusion::physical_plan::execution_plan::{CardinalityEffect, LimitBehavior};
use datafusion::physical_plan::filter_pushdown::FilterDescription;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::statistics::ChildStats;
use futures::TryStreamExt;

type Plan = Arc<dyn ExecutionPlan>;

#[derive(Debug)]
pub(crate) struct DeferProbe;

// Opening one output of a fan-in starts every input. Never defer an
// individual partition of a join: even an unpolled stream owes a report.
fn eager(plan: &Plan) -> bool {
    (plan.is::<CoalescePartitionsExec>() || plan.is::<SortPreservingMergeExec>())
        && plan.children()[0].output_partitioning().partition_count() > 1
}

fn defer(plan: Plan, ids: &[u64]) -> Result<Transformed<Plan>> {
    plan.transform_down(|node| {
        if node.is::<OnDemand>() {
            return Ok(Transformed::new(node, false, TreeNodeRecursion::Jump));
        }
        if eager(&node)
            && node.exists(|p| {
                Ok(p.downcast_ref::<ScandalExec>().is_some_and(|scan| {
                    scan.dynamic
                        .iter()
                        .any(|e| e.expression_id().is_some_and(|id| ids.contains(&id)))
                }))
            })?
        {
            return Ok(Transformed::new(
                Arc::new(OnDemand(node)) as Plan,
                true,
                TreeNodeRecursion::Jump,
            ));
        }
        Ok(Transformed::no(node))
    })
}

impl PhysicalOptimizerRule for DeferProbe {
    fn name(&self) -> &'static str {
        "scandal_defer_probe"
    }
    fn schema_check(&self) -> bool {
        true
    }
    fn optimize(&self, plan: Plan, _: &ConfigOptions) -> Result<Plan> {
        Ok(plan
            .transform_up(|node| {
                if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                    let ids: Vec<_> = join
                        .dynamic_expressions_produced()
                        .iter()
                        .filter_map(|e| e.expression_id())
                        .collect();
                    if !ids.is_empty() {
                        let probe = defer(Arc::clone(join.right()), &ids)?;
                        if probe.transformed {
                            let children = vec![Arc::clone(join.left()), probe.data];
                            return Ok(Transformed::yes(node.replace_children(
                                children,
                                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
                            )?));
                        }
                    }
                }
                Ok(Transformed::no(node))
            })?
            .data)
    }
}

#[derive(Debug)]
struct OnDemand(Plan);

impl DisplayAs for OnDemand {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::TreeRender => Ok(()),
            _ => f.write_str(self.name()),
        }
    }
}

impl ExecutionPlan for OnDemand {
    fn name(&self) -> &'static str {
        "OnDemand"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.0.properties()
    }
    fn children(&self) -> Vec<&Plan> {
        vec![&self.0]
    }
    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }
    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }
    fn limit_behavior(&self) -> LimitBehavior {
        LimitBehavior::MoveToInput
    }
    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }
    fn statistics_from_inputs(
        &self,
        input: &[Arc<Statistics>],
        _: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(Arc::clone(&input[0]))
    }
    fn try_swapping_with_projection(&self, projection: &ProjectionExec) -> Result<Option<Plan>> {
        // Let the merge decide whether the projection preserves its sort keys.
        let projection = ProjectionExec::try_new_with_schema_metadata(
            projection.expr().to_vec(),
            Arc::clone(&self.0),
            projection.schema().as_ref(),
        )?;
        Ok(self
            .0
            .try_swapping_with_projection(&projection)?
            .map(|plan| Arc::new(Self(plan)) as Plan))
    }
    fn gather_filters_for_pushdown(
        &self,
        _: FilterPushdownPhase,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        _: &ConfigOptions,
    ) -> Result<FilterDescription> {
        FilterDescription::from_children(filters, &self.children())
    }
    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Plan>,
        _: ReplaceChildrenOptions,
    ) -> Result<Plan> {
        let [child] = children.as_slice() else {
            return internal_err!("OnDemand expects one input");
        };
        // A later rewrite may have removed the fan-in.
        if !eager(child) {
            return Ok(Arc::clone(child));
        }
        Ok(Arc::new(Self(Arc::clone(child))))
    }
    fn with_new_children(self: Arc<Self>, children: Vec<Plan>) -> Result<Plan> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }
    fn execute(
        &self,
        partition: usize,
        task: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let child = Arc::clone(&self.0);
        let stream =
            futures::stream::once(async move { child.execute(partition, task) }).try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, RecordBatch};
    use datafusion::common::{JoinType, NullEquality};
    use datafusion::physical_plan::collect_partitioned;
    use datafusion::physical_plan::joins::PartitionMode;
    use datafusion::physical_plan::repartition::RepartitionExec;
    use std::time::Duration;

    use datafusion::common::stats::Precision;
    use datafusion::physical_expr::expressions::{DynamicFilterPhysicalExpr, col, lit};
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
    use datafusion::physical_plan::statistics::StatisticsContext;
    use datafusion::prelude::SessionContext;
    use futures::StreamExt;
    use tempfile::TempDir;

    #[tokio::test]
    async fn probe_opens_on_poll_and_sees_the_build_filter() -> Result<()> {
        let dir = TempDir::new().unwrap();
        let table = crate::tests::export_table(&dir).await;
        let mut scan = ScandalExec::try_new(table, vec![0], vec![], None, 2)?;
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col("b", &scan.schema())?],
            lit(true),
        ));
        scan.dynamic
            .push(Arc::<DynamicFilterPhysicalExpr>::clone(&filter));
        let scan = Arc::new(scan);
        let order = LexOrdering::new([PhysicalSortExpr::new(key(), Default::default())]).unwrap();
        let merge: Plan = Arc::new(SortPreservingMergeExec::new(
            order,
            Arc::<ScandalExec>::clone(&scan),
        ));
        let ids = [filter.expression_id().unwrap()];
        let deferred = defer(merge, &ids)?.data;
        assert!(deferred.is::<OnDemand>());
        assert!(deferred.output_ordering().is_some());
        let replaced = deferred.replace_children(
            vec![Arc::<ScandalExec>::clone(&scan)],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        assert!(!replaced.is::<OnDemand>());
        let plan: Plan = Arc::new(CoalescePartitionsExec::new(Arc::<ScandalExec>::clone(
            &scan,
        )));
        let other = DynamicFilterPhysicalExpr::new(vec![key()], lit(true));
        assert!(!defer(Arc::clone(&plan), &[other.expression_id().unwrap()])?.transformed);
        let probe = defer(plan, &[filter.expression_id().unwrap()])?.data;
        assert!(probe.is::<OnDemand>());
        drop(probe.execute(0, SessionContext::new().task_ctx())?);
        assert!(scan.stats().is_none());
        let mut stream = probe.execute(0, SessionContext::new().task_ctx())?;
        assert!(scan.stats().is_none());
        filter.update(lit(false))?;
        while let Some(batch) = stream.next().await {
            assert_eq!(batch?.num_rows(), 0);
        }
        assert!(scan.stats().is_some());
        Ok(())
    }

    #[tokio::test]
    async fn deferred_input_preserves_partition_statistics_and_order() -> Result<()> {
        let b = RecordBatch::try_from_iter(["b", "c"].map(|name| {
            (
                name,
                Arc::new(Int64Array::from(vec![42])) as arrow_array::ArrayRef,
            )
        }))?;
        let input = SessionContext::new()
            .read_batch(b)?
            .create_physical_plan()
            .await?;
        let probe = OnDemand(Arc::new(CoalescePartitionsExec::new(split(input)?)));
        let stats = StatisticsContext::new()
            .compute(&probe, &StatisticsArgs::new().with_partition(Some(0)))?;
        assert_eq!(stats.num_rows, Precision::Exact(1));
        assert_eq!(probe.maintains_input_order(), vec![true]);
        let probe = Arc::new(probe);
        let projection =
            ProjectionExec::try_new([(key(), "b".to_owned())], Arc::<OnDemand>::clone(&probe))?;
        let narrowed = probe.try_swapping_with_projection(&projection)?.unwrap();
        assert!(narrowed.is::<OnDemand>());
        assert_eq!(narrowed.schema(), projection.schema());
        Ok(())
    }

    fn key() -> Arc<dyn PhysicalExpr> {
        Arc::new(Column::new("b", 0))
    }

    fn split(input: Plan) -> Result<Plan> {
        Ok(Arc::new(RepartitionExec::try_new(
            input,
            Partitioning::Hash(vec![key()], 2),
        )?))
    }

    #[expect(
        deprecated,
        reason = "Wire the same dynamic expression into the producer and consumer in this physical plan fixture"
    )]
    fn join(
        left: Plan,
        right: Plan,
        kind: JoinType,
        mode: PartitionMode,
        filter: Option<Arc<DynamicFilterPhysicalExpr>>,
    ) -> Result<Plan> {
        let join = HashJoinExec::try_new(
            left,
            right,
            vec![(key(), key())],
            None,
            &kind,
            None,
            mode,
            NullEquality::NullEqualsNothing,
            false,
        )?;
        Ok(Arc::new(match filter {
            Some(f) => join.with_dynamic_filter_expr(f)?,
            None => join,
        }))
    }

    async fn nested(anti: bool) -> Result<usize> {
        let dir = TempDir::new().unwrap();
        let ctx = SessionContext::new();
        let table = crate::tests::export_table(&dir).await;
        let mut scan = ScandalExec::try_new(table, vec![0], vec![], None, 2)?;
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(vec![key()], lit(true)));
        scan.dynamic
            .push(Arc::<DynamicFilterPhysicalExpr>::clone(&filter));
        let probe = split(Arc::new(CoalescePartitionsExec::new(Arc::new(scan))))?;
        // Exactly one outer build partition is empty. The other needs a
        // matching probe row (or a final unmatched row from the anti join).
        let b = RecordBatch::try_from_iter([(
            "b",
            Arc::new(Int64Array::from(vec![if anti { 80000 } else { 42 }]))
                as arrow_array::ArrayRef,
        )])?;
        let build = ctx.read_batch(b)?.create_physical_plan().await?;
        let inner = if anti {
            // CollectLeft can emit the unmatched row on either partition.
            split(join(
                Arc::clone(&build),
                probe,
                JoinType::LeftAnti,
                PartitionMode::CollectLeft,
                None,
            )?)?
        } else {
            join(
                split(Arc::clone(&build))?,
                probe,
                JoinType::Inner,
                PartitionMode::Partitioned,
                Some(Arc::new(DynamicFilterPhysicalExpr::new(
                    vec![key()],
                    lit(true),
                ))),
            )?
        };
        let plan = join(
            split(build)?,
            inner,
            JoinType::Inner,
            PartitionMode::Partitioned,
            Some(filter),
        )?;
        let plan = DeferProbe.optimize(plan, &ConfigOptions::default())?;
        let output = tokio::time::timeout(
            Duration::from_secs(3),
            collect_partitioned(plan, ctx.task_ctx()),
        )
        .await
        .expect("missing partition report")?;
        Ok(output.iter().flatten().map(RecordBatch::num_rows).sum())
    }

    #[tokio::test]
    async fn empty_outer_build_does_not_strand_an_inner_report() -> Result<()> {
        assert_eq!(nested(false).await?, 1);
        Ok(())
    }

    #[tokio::test]
    async fn nested_anti_keeps_final_build_rows() -> Result<()> {
        assert_eq!(nested(true).await?, 1);
        Ok(())
    }
}
