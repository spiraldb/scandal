//! Share deterministic select-list expressions with residual predicates.
//! Run after static filters have had a chance to reach the scan and before
//! projection pushdown hides common inputs behind the scan's output slots.
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_expr::expressions::{BinaryExpr, Column};
use datafusion::physical_expr::projection::ProjectionExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion_physical_expr_common::physical_expr::is_volatile;

use super::aggregate::substitute_proj_expr;
use crate::exec::ScandalExec;

#[derive(Debug)]
pub(crate) struct Reuse;

impl PhysicalOptimizerRule for Reuse {
    fn name(&self) -> &'static str {
        "scandal_reuse_filter_outputs"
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
            Ok(match shared(&node)? {
                Some(new) => Transformed::yes(new),
                None => Transformed::no(node),
            })
        })
        .map(|t| t.data)
    }
}

// Preserve guards around expressions that can fail. Each alternative
// must require the same value before it can return a result.
fn required(test: &PhysicalExprRef, value: &PhysicalExprRef) -> bool {
    if test.eq(value) {
        return true;
    }
    let Some(bin) = test.downcast_ref::<BinaryExpr>() else {
        return false;
    };
    match bin.op() {
        Operator::Or => required(bin.left(), value) && required(bin.right(), value),
        Operator::Eq
        | Operator::NotEq
        | Operator::Lt
        | Operator::LtEq
        | Operator::Gt
        | Operator::GtEq => bin.left().eq(value) || bin.right().eq(value),
        _ => false,
    }
}

fn shared(node: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(project) = node.downcast_ref::<ProjectionExec>() else {
        return Ok(None);
    };
    let Some(filter) = project.input().downcast_ref::<FilterExec>() else {
        return Ok(None);
    };
    if filter.fetch().is_some() || filter.projection().is_some() || is_volatile(filter.predicate())
    {
        return Ok(None);
    }
    let mut test = Arc::clone(filter.predicate());
    let mut outputs = project.expr().to_vec();
    let mut source = filter.input();
    // DataFusion can already have factored part of the predicate into
    // an intermediate projection. Compare in the same input coordinates.
    if let Some(inner) = source.downcast_ref::<ProjectionExec>() {
        if !inner.input().is::<ScandalExec>() || inner.expr().iter().any(|p| is_volatile(&p.expr)) {
            return Ok(None);
        }
        let inputs: Vec<_> = inner.expr().iter().map(|p| Arc::clone(&p.expr)).collect();
        let Some(inlined) = substitute_proj_expr(&test, &inputs) else {
            return Ok(None);
        };
        test = inlined;
        for output in &mut outputs {
            let Some(expr) = substitute_proj_expr(&output.expr, &inputs) else {
                return Ok(None);
            };
            output.expr = expr;
        }
        source = inner.input();
    }
    if !source.is::<ScandalExec>()
        || outputs.iter().all(|p| p.expr.is::<Column>())
        || outputs
            .iter()
            .any(|p| !p.expr.is::<Column>() && (is_volatile(&p.expr) || !required(&test, &p.expr)))
    {
        return Ok(None);
    }
    let Some(predicate) = use_outputs(test, &outputs)? else {
        return Ok(None);
    };
    let input =
        ProjectionExec::try_new_with_schema_metadata(outputs, Arc::clone(source), &node.schema())?;
    let new = FilterExecBuilder::new(predicate, Arc::new(input))
        .with_default_selectivity(filter.default_selectivity())
        .with_batch_size(filter.batch_size())
        .build()?;
    Ok((new.schema() == node.schema()).then(|| Arc::new(new) as _))
}

fn use_outputs(
    expr: PhysicalExprRef,
    outputs: &[ProjectionExpr],
) -> Result<Option<PhysicalExprRef>> {
    let mut complete = true;
    let rewritten = expr.transform_down(|expr| {
        if let Some(i) = outputs.iter().position(|item| item.expr.eq(&expr)) {
            return Ok(Transformed::new(
                Arc::new(Column::new(&outputs[i].alias, i)) as PhysicalExprRef,
                true,
                TreeNodeRecursion::Jump,
            ));
        }
        complete &= !expr.is::<Column>();
        Ok(Transformed::no(expr))
    })?;
    Ok(complete.then_some(rewritten.data))
}
