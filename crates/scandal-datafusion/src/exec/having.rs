//! A HAVING bound is valid only for the complete input of the final count.
use std::sync::Arc;

use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::{Partitioning, PhysicalExprRef};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use vortex_expr::{Expression, col, eq, gt, gt_eq, lit, lt, lt_eq, not_eq};

use super::aggregate::top_field_ordinal;
use super::{ScanEmit, ScandalAggExpr, ScandalExec};
use crate::expr::is_infallible;
use crate::rules::downcast_plan;

type Plan = Arc<dyn ExecutionPlan>;

impl ScandalExec {
    pub(crate) fn push_having(node: &Plan) -> Result<Option<Plan>> {
        let Some(filter) = downcast_plan::<FilterExec>(node) else {
            return Ok(None);
        };
        let Some(test) = count_comparison(filter.predicate()) else {
            return Ok(None);
        };
        attach(filter.input(), test, false)?
            .map(|input| replace(node, input))
            .transpose()
    }

    fn with_having(&self, test: Expression) -> Option<Self> {
        let ScanEmit::GroupBy(group) = &self.emit else {
            return None;
        };
        let ([key], [ScandalAggExpr::CountStar]) = (group.key_exprs(), group.aggs()) else {
            return None;
        };
        // DataFusion merges count states into a signed Int64.
        if self.table.0.plan.rows() > i64::MAX as u64
            || self.having.is_some()
            || self.top_n.is_some()
            || self.limit.is_some()
            || self.aggregate_rows.is_some()
            || self.skip != 0
            || self.positioned()
            || !self.dynamic.is_empty()
            || self
                .filters
                .iter()
                .any(|p| p.has_residual() || !is_infallible(p.expr()))
            || !self.schema.field(0).data_type().is_integer()
        {
            return None;
        }
        let root = self.table.0.plan.dtype();
        top_field_ordinal(&key.bind(root).ok()?, root)?;
        let dtype = self.query().ok()?.dtype(root).ok()?;
        let mut next = self.fresh();
        next.having = Some(test.bind(&dtype).ok()?);
        Some(next)
    }
}

fn replace(parent: &Plan, child: Plan) -> Result<Plan> {
    Arc::clone(parent).replace_children(
        vec![child],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
}

// Every partition of one ScandalExec draws workers from the same Host.scan.
// Trace the entire input through lossless unary operators to exactly one leaf.
fn attach(plan: &Plan, test: Expression, merged: bool) -> Result<Option<Plan>> {
    if plan.fetch().is_some() {
        return Ok(None);
    }
    if let Some(scan) = downcast_plan::<ScandalExec>(plan) {
        return Ok(if merged {
            scan.with_having(test).map(|next| Arc::new(next) as Plan)
        } else {
            None
        });
    }
    let mut merged = merged;
    if let Some(merge) = downcast_plan::<AggregateExec>(plan) {
        let groups = merge.group_expr();
        let ([(key, _)], [count]) = (groups.expr(), merge.aggr_expr()) else {
            return Ok(None);
        };
        if merged
            || merge.limit_options().is_some()
            || !matches!(
                merge.mode(),
                AggregateMode::Final | AggregateMode::FinalPartitioned
            )
            || groups.has_grouping_set()
            || !groups.null_expr().is_empty()
            || groups.groups().len() > 1
            || groups.groups().iter().flatten().any(|flag| *flag)
            || key.downcast_ref::<Column>().map(Column::index) != Some(0)
            || !ScandalAggExpr::CountStar.matches_final(count)
            || merge.filter_expr().iter().any(Option::is_some)
        {
            return Ok(None);
        }
        merged = true;
    } else if let Some(exchange) = downcast_plan::<RepartitionExec>(plan) {
        match exchange.partitioning() {
            Partitioning::RoundRobinBatch(_) => {}
            Partitioning::Hash(keys, _) if keys.iter().all(|key| key.is::<Column>()) => {}
            _ => return Ok(None),
        }
    } else if downcast_plan::<BufferExec>(plan).is_none()
        && downcast_plan::<CooperativeExec>(plan).is_none()
        && downcast_plan::<CoalescePartitionsExec>(plan).is_none()
    {
        return Ok(None);
    }
    attach(plan.children()[0], test, merged)?
        .map(|child| replace(plan, child))
        .transpose()
}

fn count_comparison(predicate: &PhysicalExprRef) -> Option<Expression> {
    let binary = predicate.downcast_ref::<BinaryExpr>()?;
    let (column, op, literal) = if binary.left().downcast_ref::<Column>().is_some() {
        (binary.left(), *binary.op(), binary.right())
    } else {
        (binary.right(), binary.op().swap()?, binary.left())
    };
    if column.downcast_ref::<Column>()?.index() != 1 {
        return None;
    }
    let ScalarValue::Int64(Some(n)) = literal.downcast_ref::<Literal>()?.value() else {
        return None;
    };
    let count = col("a0");
    let bound = lit(u64::try_from(*n).ok()?);
    Some(match op {
        Operator::Eq => eq(count, bound),
        Operator::NotEq => not_eq(count, bound),
        Operator::Gt => gt(count, bound),
        Operator::GtEq => gt_eq(count, bound),
        Operator::Lt => lt(count, bound),
        Operator::LtEq => lt_eq(count, bound),
        _ => return None,
    })
}
