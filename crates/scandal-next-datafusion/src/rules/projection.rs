//! DataFusion often embeds scalar projections in the first aggregation.
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::projection::ProjectionExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion_physical_expr_common::physical_expr::is_volatile;

/// Expose scalar arguments to the scan's ordinary projection rule. The
/// aggregate, its states and its merge stay in DataFusion.
#[derive(Debug)]
pub struct ScalarInputs(pub fn(&dyn ExecutionPlan) -> bool);

impl PhysicalOptimizerRule for ScalarInputs {
    fn name(&self) -> &'static str {
        "scandal_scalar_inputs"
    }
    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            // Common subexpressions may become projections after DataFusion's own pass.
            if let Some(p) = node.downcast_ref::<ProjectionExec>()
                && (self.0)(p.input().as_ref())
                && let Some(scan) = p.input().try_swapping_with_projection(p)?
            {
                return Ok(Transformed::yes(scan));
            }
            let Some(agg) = node.downcast_ref::<AggregateExec>() else {
                return Ok(Transformed::no(node));
            };
            let coop = agg.input().downcast_ref::<CooperativeExec>();
            let source = coop.map_or(agg.input(), CooperativeExec::input);
            if !matches!(
                agg.mode(),
                AggregateMode::Partial | AggregateMode::Single | AggregateMode::SinglePartitioned
            ) || !(self.0)(source.as_ref())
                || agg.group_expr().has_grouping_set()
                || !agg.dynamic_expressions_produced().is_empty()
                || agg.limit_options().is_some()
                || agg.filter_expr().iter().any(Option::is_some)
                || agg
                    .aggr_expr()
                    .iter()
                    .any(|a| !a.order_bys().is_empty() || a.expressions().iter().any(is_volatile))
                || agg.group_expr().expr().iter().any(|(e, _)| is_volatile(e))
            {
                return Ok(Transformed::no(node));
            }
            let mut slots: Vec<ProjectionExpr> = Vec::new();
            let mut slot = |expr: PhysicalExprRef| -> PhysicalExprRef {
                if expr.is::<Literal>() {
                    return expr;
                }
                let index = slots
                    .iter()
                    .position(|s| s.expr.eq(&expr))
                    .unwrap_or_else(|| {
                        let index = slots.len();
                        slots.push(ProjectionExpr::new(expr, format!("arg{index}")));
                        index
                    });
                Arc::new(Column::new(&slots[index].alias, index))
            };
            let keys = agg
                .group_expr()
                .expr()
                .iter()
                .map(|(e, name)| (slot(Arc::clone(e)), name.clone()))
                .collect();
            let measures = agg
                .aggr_expr()
                .iter()
                .map(|a| {
                    a.with_new_expressions(
                        a.expressions().into_iter().map(&mut slot).collect(),
                        vec![],
                    )
                    .map(Arc::new)
                })
                .collect::<Option<Vec<_>>>();
            let Some(measures) = measures else {
                return Ok(Transformed::no(node));
            };
            if slots.iter().all(|s| s.expr.is::<Column>()) {
                return Ok(Transformed::no(node));
            }
            let project = ProjectionExec::try_new(slots, Arc::clone(source))?;
            let Some(mut input) = source.try_swapping_with_projection(&project)? else {
                return Ok(Transformed::no(node));
            };
            if coop.is_some() {
                input = Arc::new(CooperativeExec::new(input));
            }
            let result = AggregateExec::try_new(
                *agg.mode(),
                PhysicalGroupBy::new_single(keys),
                measures,
                agg.filter_expr().to_vec(),
                Arc::clone(&input),
                input.schema(),
            )?;
            if result.schema() != agg.schema() {
                return Ok(Transformed::no(node));
            }
            Ok(Transformed::yes(Arc::new(result) as Arc<dyn ExecutionPlan>))
        })
        .map(|t| t.data)
    }
}
