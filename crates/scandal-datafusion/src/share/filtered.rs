//! Share a selective fact scan with a grouped subquery on the same key.

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, ExprSchema, JoinType, NullEquality, Result};
use datafusion::functions_aggregate::average::Avg;
use datafusion::functions_aggregate::count::Count;
use datafusion::functions_aggregate::min_max::{Max, Min};
use datafusion::logical_expr::{
    Expr, Join, LogicalPlan, MaterializedCte, MaterializedCteId, MaterializedCtePlan,
    MaterializedCteScan, Projection, TableScan,
};
use datafusion::optimizer::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

use super::{reusable, safe_body, unalias};

/// Share rows between a filtered inner join and a grouped aggregate used
/// to test those same rows. Install with `SessionStateBuilder::with_optimizer_rule`
/// after the built-in decorrelation and projection pruning rules.
///
/// This trades a second scan of the fact table for another scan of the
/// filtered dimension and a spillable DataFusion materialization. Opt in
/// for selective dimensions. Dense joins can make materialization costly.
#[derive(Debug)]
pub struct ShareFilteredAggregates;

impl OptimizerRule for ShareFilteredAggregates {
    fn name(&self) -> &str {
        "scandal_share_filtered_aggregates"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let Some(inputs) = Inputs::match_plan(&plan) else {
            return Ok(Transformed::no(plan));
        };
        // Reject volatile projections and residuals as well as dimension
        // predicates. Only the matching groups will now be evaluated.
        if !safe_body(&plan, |f| {
            let fun = f.func.inner();
            fun.is::<Avg>() || fun.is::<Count>() || fun.is::<Min>() || fun.is::<Max>()
        })? {
            return Ok(Transformed::no(plan));
        }
        inputs.share(&plan).map(Transformed::yes)
    }
}

fn equijoin(join: &Join, kind: JoinType) -> Option<(&Column, &Column)> {
    let [(Expr::Column(left), Expr::Column(right))] = join.on.as_slice() else {
        return None;
    };
    (join.join_type == kind
        && !join.null_aware
        && join.null_equality == NullEquality::NullEqualsNothing)
        .then_some((left, right))
}

fn projected_input(input: &Arc<LogicalPlan>) -> Option<&Arc<LogicalPlan>> {
    match input.as_ref() {
        LogicalPlan::Projection(p) => p
            .expr
            .iter()
            .all(|e| matches!(e, Expr::Column(_)))
            .then_some(&p.input),
        _ => Some(input),
    }
}

// The aggregate must group by exactly the key exposed on the join's
// right side. A computed key or an additional grouping column is unsafe.
fn grouped_scan<'a>(
    plan: &'a LogicalPlan,
    key: &Column,
    fact_key: &Column,
) -> Option<&'a TableScan> {
    let LogicalPlan::SubqueryAlias(alias) = plan else {
        return None;
    };
    let position = alias.schema.index_of_column(key).ok()?;
    let input = match alias.input.as_ref() {
        LogicalPlan::Projection(p) => {
            if !matches!(p.expr.get(position)?, Expr::Column(c) if c == fact_key) {
                return None;
            }
            p.input.as_ref()
        }
        input if position == 0 => input,
        _ => return None,
    };
    let LogicalPlan::Aggregate(grouped) = input else {
        return None;
    };
    let [Expr::Column(group)] = grouped.group_expr.as_slice() else {
        return None;
    };
    let [measure] = grouped.aggr_expr.as_slice() else {
        return None;
    };
    let Expr::AggregateFunction(f) = unalias(measure) else {
        return None;
    };
    let LogicalPlan::TableScan(scan) = grouped.input.as_ref() else {
        return None;
    };
    let [Expr::Column(value)] = f.params.args.as_slice() else {
        return None;
    };
    (group == fact_key
        && f.params.filter.is_none()
        && f.params.order_by.is_empty()
        && !scan
            .projected_schema
            .field_from_column(value)
            .ok()?
            .data_type()
            .is_floating())
    .then_some(scan)
}

struct Inputs<'a> {
    fact: &'a Arc<LogicalPlan>,
    dimension: &'a Arc<LogicalPlan>,
    inner: &'a Join,
    source: &'a TableScan,
}

impl<'a> Inputs<'a> {
    fn match_plan(plan: &'a LogicalPlan) -> Option<Self> {
        let LogicalPlan::Join(semi) = plan else {
            return None;
        };
        let (outer_key, group_key) = equijoin(semi, JoinType::LeftSemi)?;
        let LogicalPlan::Join(inner) = projected_input(&semi.left)?.as_ref() else {
            return None;
        };
        let (left, right) = equijoin(inner, JoinType::Inner)?;
        if inner.filter.is_some() || semi.filter.is_none() {
            return None;
        }
        let (fact, fact_key, dimension, dim_key) = if matches!(inner.left.as_ref(), LogicalPlan::TableScan(t) if t.filters.is_empty())
        {
            (&inner.left, left, &inner.right, right)
        } else {
            (&inner.right, right, &inner.left, left)
        };
        let LogicalPlan::TableScan(source) = fact.as_ref() else {
            return None;
        };
        // Exact pushdown can move the entire filter into the scan.
        let dim = match projected_input(dimension)?.as_ref() {
            LogicalPlan::Filter(filter) => {
                let LogicalPlan::TableScan(scan) = filter.input.as_ref() else {
                    return None;
                };
                scan
            }
            LogicalPlan::TableScan(scan) if !scan.filters.is_empty() => scan,
            _ => return None,
        };
        let other = grouped_scan(&semi.right, group_key, fact_key)?;
        if (outer_key != fact_key && outer_key != dim_key)
            || !Arc::ptr_eq(&source.source, &other.source)
            || source.table_name != other.table_name
            || Arc::ptr_eq(&source.source, &dim.source)
            || !source.filters.is_empty()
            || !other.filters.is_empty()
            || !reusable(source)
            || !reusable(other)
            || !reusable(dim)
            || !other
                .projected_schema
                .columns()
                .iter()
                .all(|c| fact.schema().has_column(c))
        {
            return None;
        }
        Some(Self {
            fact,
            dimension,
            inner,
            source,
        })
    }

    fn share(&self, plan: &LogicalPlan) -> Result<LogicalPlan> {
        // A semijoin retains every matching fact once even if several
        // dimension rows have that key. The original inner join below the
        // consumer restores the correct multiplicity after materialization.
        let mut on = self.inner.on.clone();
        if Arc::ptr_eq(self.fact, &self.inner.left) {
            for (a, b) in &mut on {
                std::mem::swap(a, b);
            }
        }
        let producer = Join::try_new(
            Arc::clone(self.dimension),
            Arc::clone(self.fact),
            on,
            None,
            JoinType::RightSemi,
            self.inner.join_constraint,
            self.inner.null_equality,
            false,
        )?;
        let id = MaterializedCteId::next();
        let name = self.source.table_name.to_string();
        let scan = LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(
            MaterializedCteScan::new(id, &name, Arc::clone(self.fact.schema())),
        ));
        let body = plan
            .clone()
            .transform_down(|node| {
                if let LogicalPlan::TableScan(t) = &node
                    && Arc::ptr_eq(&t.source, &self.source.source)
                {
                    let replacement = if node.schema() == scan.schema() {
                        scan.clone()
                    } else {
                        LogicalPlan::Projection(Projection::new_from_schema(
                            Arc::new(scan.clone()),
                            Arc::clone(node.schema()),
                        ))
                    };
                    return Ok(Transformed::yes(replacement));
                }
                Ok(Transformed::no(node))
            })?
            .data;
        let cte = MaterializedCte::try_new(
            id,
            name,
            Arc::new(LogicalPlan::Join(producer)),
            Arc::new(body),
        )?;
        Ok(LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)))
    }
}
