//! Preserve the row prefix selected by a fused fetch across native filter pushdown.

use std::any::Any;
use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_plan::ExecutionPlan;
#[expect(deprecated, reason = "DF56 still supports plans with this operator")]
use datafusion::physical_plan::coalesce_batches::CoalesceBatchesExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::limit::LocalLimitExec;
#[derive(Debug)]
pub struct RestoreFetch(fn(&dyn ExecutionPlan) -> bool);

type Plan = Arc<dyn ExecutionPlan>;

impl RestoreFetch {
    /// Protect fused fetches above a ScanDAL scan.
    pub const fn with_scan(scan: fn(&dyn ExecutionPlan) -> bool) -> Self {
        Self(scan)
    }

    // A custom session can replace or reorder individual optimizer passes.
    // A guard before the pre-pass alone cannot protect runtime filters.
    pub(crate) fn guards(session: &dyn Session) -> bool {
        let rules = session.physical_optimizers();
        let mut guarded = false;
        for (i, rule) in rules.iter().enumerate() {
            if (rule.as_ref() as &dyn Any).is::<FilterPushdown>() {
                if i == 0 || !(rules[i - 1].as_ref() as &dyn Any).is::<Self>() {
                    return false;
                }
                guarded = true;
            }
        }
        guarded
    }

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

    // Return scan presence with each rewritten subtree so nested fetches cost one walk.
    fn rewrite(&self, plan: Plan, guarded: bool) -> Result<(Transformed<Plan>, bool)> {
        let concrete = plan.as_ref() as &dyn Any;
        let mut has_scan = self.0(plan.as_ref());
        let guards_child = concrete.is::<LocalLimitExec>();
        let rewritten = plan.map_children(|child| {
            let (child, found) = self.rewrite(child, guards_child)?;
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
        let (rewritten, _) = self.rewrite(plan, false)?;
        Ok(rewritten.data)
    }

    fn name(&self) -> &'static str {
        "scandal_restore_fetch"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
