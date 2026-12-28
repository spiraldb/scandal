//! HashJoin opens both children before it polls the build. Opening a
//! coalescer starts its input tasks, even through a repartition and a
//! nested join. Start the probe on demand so those scans see the build.
use super::*;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::ChildrenPropertiesMode;
use datafusion::physical_plan::joins::HashJoinExec;
use futures::TryStreamExt;

type Plan = Arc<dyn ExecutionPlan>;

#[derive(Debug)]
pub(crate) struct DeferProbe;

fn eager_scan(plan: &Plan, eager: bool) -> bool {
    if let Some(scan) = plan.downcast_ref::<NextExec>() {
        return eager && !scan.dynamic.is_empty();
    }
    let eager = eager || plan.is::<CoalescePartitionsExec>();
    plan.children().iter().any(|child| eager_scan(child, eager))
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
                if let Some(join) = node.downcast_ref::<HashJoinExec>()
                    && !join.dynamic_expressions_produced().is_empty()
                    && !join.right().is::<OnDemand>()
                    && eager_scan(join.right(), false)
                {
                    let children: Vec<Plan> = vec![
                        Arc::clone(join.left()),
                        Arc::new(OnDemand(Arc::clone(join.right()))),
                    ];
                    return Ok(Transformed::yes(node.replace_children(
                        children,
                        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
                    )?));
                }
                Ok(Transformed::no(node))
            })?
            .data)
    }
}

#[derive(Debug)]
struct OnDemand(Plan);

impl DisplayAs for OnDemand {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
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
    use datafusion::physical_expr::expressions::{DynamicFilterPhysicalExpr, col, lit};
    use datafusion::prelude::SessionContext;
    use futures::StreamExt;
    use tempfile::TempDir;

    #[tokio::test]
    async fn probe_opens_on_poll_and_sees_the_build_filter() -> Result<()> {
        let dir = TempDir::new().unwrap();
        let table = crate::tests::export_table(&dir).await;
        let mut scan = NextExec::try_new(table, vec![0], vec![], None, 2)?;
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![col("b", &scan.schema())?],
            lit(true),
        ));
        scan.dynamic.push(filter.clone());
        let scan = Arc::new(scan);
        let plan: Plan = Arc::new(CoalescePartitionsExec::new(scan.clone()));
        assert!(eager_scan(&plan, false));
        let probe = OnDemand(plan);
        let mut stream = probe.execute(0, SessionContext::new().task_ctx())?;
        assert!(scan.stats().is_none());
        filter.update(lit(false))?;
        while let Some(batch) = stream.next().await {
            assert_eq!(batch?.num_rows(), 0);
        }
        assert!(scan.stats().is_some());
        Ok(())
    }
}
