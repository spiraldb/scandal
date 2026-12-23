//! Preserve the row prefix selected by a fused fetch across native filter pushdown.

use std::any::Any;
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
#[expect(deprecated, reason = "DF56 still supports plans with this operator")]
use datafusion::physical_plan::coalesce_batches::CoalesceBatchesExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::limit::LocalLimitExec;
use datafusion::physical_plan::projection::ProjectionExec;

use crate::exec::ScandalProjectExec;
use crate::{ScandalExec, ScandalUnnestExec};

#[derive(Debug)]
pub(super) struct RestoreFetch;

type Plan = Arc<dyn ExecutionPlan>;

impl RestoreFetch {
    // These DF56 operators forward incoming filters even with fetch set. SortExec already
    // blocks incoming filters and must retain its fetch to generate its own Top-K filter.
    #[expect(deprecated, reason = "DF56 still supports plans with this operator")]
    fn forwards_filters(plan: &dyn ExecutionPlan) -> bool {
        let plan = plan as &dyn Any;
        plan.is::<FilterExec>()
            || plan.is::<CoalescePartitionsExec>()
            || plan.is::<CoalesceBatchesExec>()
            || plan.is::<HashJoinExec>()
    }

    // A coalescer has one output. Its fetch bounds the total demand
    // through projections and non-binding per-partition limits. A tighter
    // local cap still needs contributions from multiple partitions.
    fn child_budget(plan: &dyn ExecutionPlan, budget: Option<usize>) -> Option<usize> {
        let concrete = plan as &dyn Any;
        if concrete.is::<CoalescePartitionsExec>() {
            plan.fetch()
        } else if concrete.is::<ProjectionExec>() {
            budget
        } else if let Some(local) = concrete.downcast_ref::<LocalLimitExec>() {
            budget.filter(|&rows| rows <= local.fetch())
        } else {
            None
        }
    }

    // Return scan presence with each rewritten subtree so nested fetches cost one walk.
    fn rewrite(
        plan: Plan,
        guarded: bool,
        budget: Option<usize>,
    ) -> Result<(Transformed<Plan>, bool)> {
        // A delegated downcast would discard the wrapper when replacing the node.
        let concrete = plan.as_ref() as &dyn Any;
        if let Some(rows) = budget {
            if let Some(scan) = concrete.downcast_ref::<ScandalExec>()
                && let Some(limited) = scan.with_shared_budget(rows)
            {
                return Ok((Transformed::yes(Arc::new(limited)), true));
            }
            if let Some(proj) = concrete.downcast_ref::<ScandalProjectExec>()
                && let Some(limited) = proj.with_shared_budget(rows)
            {
                return Ok((Transformed::yes(Arc::new(limited)), true));
            }
        }
        let child_budget = Self::child_budget(plan.as_ref(), budget);
        let mut has_scan = plan.is::<ScandalExec>()
            || plan.is::<ScandalProjectExec>()
            || plan.is::<ScandalUnnestExec>();
        let guards_child = concrete.is::<LocalLimitExec>();
        let rewritten = plan.map_children(|child| {
            let (child, found) = Self::rewrite(child, guards_child, child_budget)?;
            has_scan |= found;
            Ok(child)
        })?;
        let node = &rewritten.data;
        if !guarded
            && has_scan
            && let Some(fetch) = node.fetch()
            && Self::forwards_filters(node.as_ref())
        {
            // Block parent predicates while letting this operator push its own. Keep
            // the fused fetch so a coalescer can flush as soon as it has enough rows,
            // even if the next input batch is still pending.
            let limit: Plan = Arc::new(LocalLimitExec::new(rewritten.data, fetch));
            return Ok((Transformed::yes(limit), true));
        }
        Ok((rewritten, has_scan))
    }
}

impl PhysicalOptimizerRule for RestoreFetch {
    fn optimize(&self, plan: Plan, _config: &ConfigOptions) -> Result<Plan> {
        let (rewritten, _) = Self::rewrite(plan, false, None)?;
        Ok(rewritten.data)
    }

    fn name(&self) -> &'static str {
        "scandal_restore_fetch"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{DataType, Field, Schema};
    use datafusion::catalog::TableProvider;
    use datafusion::common::config::ConfigOptions;
    use datafusion::execution::SessionStateBuilder;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, col, lit};
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
    use datafusion::physical_optimizer::limit_pushdown::LimitPushdown;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
    use datafusion::physical_plan::limit::LocalLimitExec;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use object_store::memory::InMemory;

    use super::{Plan, RestoreFetch};
    use crate::{
        ScandalExec, ScandalTableConfig, ScandalTableProvider, register_scandal_new_rules,
        register_scandal_rules,
    };

    #[test]
    fn both_installers_preserve_the_same_phase_order() -> Result<(), Box<dyn std::error::Error>> {
        let names = |builder: SessionStateBuilder| {
            builder
                .build()
                .physical_optimizers()
                .iter()
                .map(|rule| rule.name().to_owned())
                .collect::<Vec<_>>()
        };
        let once = names(register_scandal_new_rules(register_scandal_rules(
            SessionStateBuilder::new(),
        )));
        let reverse =
            register_scandal_rules(register_scandal_new_rules(SessionStateBuilder::new()));
        assert_eq!(
            once,
            names(register_scandal_new_rules(register_scandal_rules(reverse)))
        );
        let queued = SessionStateBuilder::new()
            .with_physical_optimizer_rules(vec![])
            .with_physical_optimizer_rule(Arc::new(LimitPushdown::new()))
            .with_physical_optimizer_rule(Arc::new(FilterPushdown::new_post_optimization()));
        let custom = names(register_scandal_rules(queued));
        let post = custom
            .iter()
            .position(|name| name == "FilterPushdown(Post)")
            .ok_or("missing post pass")?;
        let limit = custom
            .iter()
            .position(|name| name == "LimitPushdown")
            .ok_or("missing limit pass")?;
        assert!(
            custom[limit + 1..post]
                .iter()
                .any(|n| n == "scandal_restore_fetch")
        );
        let phases: Vec<_> = once
            .iter()
            .map(String::as_str)
            .filter(|name| {
                matches!(
                    *name,
                    "scandal_restore_fetch"
                        | "FilterPushdown"
                        | "LimitPushdown"
                        | "scandal_topk_late_materialize_probe"
                        | "PushdownSort"
                        | "FilterPushdown(Post)"
                        | "scandal_runtime_bloom_filter_pushdown"
                )
            })
            .collect();
        assert_eq!(
            phases,
            [
                "scandal_restore_fetch",
                "FilterPushdown",
                "LimitPushdown",
                "scandal_restore_fetch",
                "scandal_topk_late_materialize_probe",
                "PushdownSort",
                "scandal_restore_fetch",
                "FilterPushdown(Post)",
                "scandal_runtime_bloom_filter_pushdown",
            ]
        );
        Ok(())
    }

    async fn two_partitions(limit: Option<usize>) -> datafusion::common::Result<Plan> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let provider = ScandalTableProvider::try_from_lazy_files(
            Arc::new(scandal_parquet::ParquetFormat::new(
                scandal_parquet::ParquetSession::new(),
            )),
            Arc::clone(&schema),
            Arc::new(InMemory::new()),
            ["data.parquet"],
            ScandalTableConfig::new().with_exact_lazy_schema(true),
        )?;
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(2));
        provider.scan(&ctx.state(), None, &[], limit).await
    }

    #[tokio::test]
    async fn global_budget_cannot_replace_tighter_local_limit()
    -> Result<(), Box<dyn std::error::Error>> {
        let scan = two_partitions(Some(20)).await?;
        let local = Arc::new(LocalLimitExec::new(scan, 1));
        let plan = LimitPushdown::new().optimize(local, &ConfigOptions::default())?;
        let local = plan
            .downcast_ref::<LocalLimitExec>()
            .ok_or("lost tighter limit")?;
        assert_eq!(local.fetch(), 1);
        let scan = local
            .input()
            .downcast_ref::<ScandalExec>()
            .ok_or("lost scan")?;
        assert_eq!(scan.output_partitions(), 2);
        assert_eq!(scan.limit(), Some(20));
        Ok(())
    }

    async fn limited_filter() -> datafusion::common::Result<Plan> {
        let scan = two_partitions(None).await?;
        let schema = scan.schema();
        let id = col("id", &schema)?;
        let inner = Arc::new(BinaryExpr::new(id, Operator::Gt, lit(0_i64)));
        let limited = FilterExecBuilder::new(inner, scan)
            .with_fetch(Some(2))
            .build()?;
        Ok(Arc::new(limited))
    }

    #[tokio::test]
    async fn only_nonbinding_local_caps_pass_a_shared_fetch()
    -> Result<(), Box<dyn std::error::Error>> {
        let config = ConfigOptions::default();
        for (local_rows, shared) in [(1, None), (4, Some(4)), (5, Some(4))] {
            let scan = two_partitions(None).await?;
            let local = Arc::new(LocalLimitExec::new(scan, local_rows));
            let coalesce = Arc::new(CoalescePartitionsExec::new(local).with_fetch(Some(4)));
            let guarded = RestoreFetch.optimize(coalesce, &config)?;
            let guard = guarded
                .downcast_ref::<LocalLimitExec>()
                .ok_or("missing guard")?;
            let coalesce = guard
                .input()
                .downcast_ref::<CoalescePartitionsExec>()
                .ok_or("missing coalescer")?;
            let local = coalesce
                .input()
                .downcast_ref::<LocalLimitExec>()
                .ok_or("lost local limit")?;
            let scan = local
                .input()
                .downcast_ref::<ScandalExec>()
                .ok_or("lost scan")?;
            assert_eq!(scan.limit(), shared);
        }
        Ok(())
    }

    #[tokio::test]
    async fn guard_retains_fused_fetch_and_is_idempotent() -> Result<(), Box<dyn std::error::Error>>
    {
        let config = ConfigOptions::default();
        let limited = limited_filter().await?;
        let guarded = RestoreFetch.optimize(Arc::clone(&limited), &config)?;
        let guard = guarded
            .downcast_ref::<LocalLimitExec>()
            .ok_or("missing guard")?;
        assert!(Arc::ptr_eq(guard.input(), &limited));
        assert_eq!(guard.input().fetch(), Some(2));
        let repeated = RestoreFetch.optimize(Arc::clone(&guarded), &config)?;
        assert!(Arc::ptr_eq(&guarded, &repeated));

        let unrelated: Plan = Arc::new(
            CoalescePartitionsExec::new(Arc::new(EmptyExec::new(limited.schema())))
                .with_fetch(Some(2)),
        );
        let unchanged = RestoreFetch.optimize(Arc::clone(&unrelated), &config)?;
        assert!(Arc::ptr_eq(&unchanged, &unrelated));
        Ok(())
    }

    #[tokio::test]
    async fn only_the_filters_own_predicate_reaches_the_scan()
    -> Result<(), Box<dyn std::error::Error>> {
        let config = ConfigOptions::default();
        let limited = limited_filter().await?;
        let id = col("id", &limited.schema())?;
        let outer = Arc::new(BinaryExpr::new(id, Operator::Lt, lit(10_i64)));
        let parent = Arc::new(FilterExec::try_new(outer, limited)?);
        let guarded = RestoreFetch.optimize(parent, &config)?;
        let pushed = FilterPushdown::new().optimize(guarded, &config)?;
        let parent = pushed
            .downcast_ref::<FilterExec>()
            .ok_or("lost outer predicate")?;
        let limit = parent
            .input()
            .downcast_ref::<LocalLimitExec>()
            .ok_or("lost limit")?;
        assert_eq!(limit.fetch(), 2);
        // DF removes the exact filter and preserves its fetch as a local limit
        // because a multi-partition scan cannot apply it as a shared row budget.
        let local = limit
            .input()
            .downcast_ref::<LocalLimitExec>()
            .ok_or("lost per-partition fetch")?;
        assert_eq!(local.fetch(), 2);
        let scan = local
            .input()
            .downcast_ref::<ScandalExec>()
            .ok_or("missing scan")?;
        assert_eq!(scan.output_partitions(), 2);
        assert_eq!(scan.limit(), None);
        assert_eq!(scan.pushed_predicates().len(), 1);
        Ok(())
    }
}
