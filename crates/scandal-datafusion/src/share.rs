//! Opt-in DataFusion rules for sharing grouped results and filtered inputs.

mod existence;
mod filtered;
mod sums;
pub use existence::ShareExistenceChecks;
pub use filtered::ShareFilteredAggregates;
pub use sums::ReuseGroupedSums;

use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, JoinType, NullEquality, Result};
use datafusion::datasource::source_as_provider;
use datafusion::functions_aggregate::count::Count;
use datafusion::functions_aggregate::min_max::{Max, Min};
use datafusion::functions_aggregate::sum::Sum;
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::{
    Expr, Join, LogicalPlan, MaterializedCte, MaterializedCteId, MaterializedCtePlan,
    MaterializedCteScan, Operator, SubqueryAlias, TableScan,
};
use datafusion::optimizer::analyzer::AnalyzerRule;

use crate::ScandalTableProvider;

/// Share a grouped CTE between a relation and a scalar MIN or MAX in its filter.
///
/// The grouped result must have one SUM, COUNT, MIN or MAX measure, over
/// a reusable Scandal source. Each consumer keeps its own filters.
///
/// Install with `SessionStateBuilder::with_analyzer_rule` after type coercion.
/// This is opt-in because DataFusion does not preserve `NOT MATERIALIZED` in
/// the logical plan. DataFusion accounts for the grouped rows and can spill
/// them. No state is shared between queries.
#[derive(Debug)]
pub struct ShareGroupedAggregates;

impl AnalyzerRule for ShareGroupedAggregates {
    fn name(&self) -> &str {
        "scandal_share_grouped_aggregates"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        Ok(plan.transform_up(share_filter)?.data)
    }
}

// Keep the binding in the query block that uses the scalar. A subquery in
// EXISTS, for instance, can lose its entire projection during optimization.
fn share_filter(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Filter(filter) = &plan else {
        return Ok(Transformed::no(plan));
    };
    let mut candidates = Vec::new();
    filter.predicate.apply(|expr| {
        if let Expr::ScalarSubquery(subquery) = expr
            && subquery.outer_ref_columns.is_empty()
            && let Some(alias) = full_consumer(&subquery.subquery)
            && !candidates.iter().any(|other| same_body(other, alias))
        {
            candidates.push(alias.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let mut result = Transformed::no(plan);
    for alias in candidates {
        result = result.transform_data(|plan| share(plan, alias))?;
    }
    Ok(result)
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

fn unalias(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias(alias) => &alias.expr,
        other => other,
    }
}

// A global MIN/MAX of the grouped measure needs every group. Materializing
// an arbitrary self-join could instead defeat both consumers' predicates.
// Follow the column through renames and reject extra measures or computed
// outputs that an inline plan could prune (including fallible expressions).
fn full_consumer(plan: &LogicalPlan) -> Option<&SubqueryAlias> {
    let reduce = match plan {
        LogicalPlan::Projection(p)
            if p.expr.len() == 1 && matches!(unalias(p.expr.first()?), Expr::Column(_)) =>
        {
            p.input.as_ref()
        }
        _ => plan,
    };
    let LogicalPlan::Aggregate(reduce) = reduce else {
        return None;
    };
    let [expr] = reduce.aggr_expr.as_slice() else {
        return None;
    };
    let Expr::AggregateFunction(f) = unalias(expr) else {
        return None;
    };
    let [Expr::Column(measure)] = f.params.args.as_slice() else {
        return None;
    };
    if !reduce.group_expr.is_empty()
        || f.params.filter.is_some()
        || !(f.func.inner().is::<Min>() || f.func.inner().is::<Max>())
    {
        return None;
    }
    let LogicalPlan::SubqueryAlias(alias) = reduce.input.as_ref() else {
        return None;
    };
    let position = alias.schema.index_of_column(measure).ok()?;
    let (grouped, position) = match alias.input.as_ref() {
        LogicalPlan::Projection(p) => {
            if !p.expr.iter().all(|e| matches!(unalias(e), Expr::Column(_))) {
                return None;
            }
            let Expr::Column(column) = unalias(p.expr.get(position)?) else {
                return None;
            };
            (
                p.input.as_ref(),
                p.input.schema().index_of_column(column).ok()?,
            )
        }
        input => (input, position),
    };
    let LogicalPlan::Aggregate(grouped) = grouped else {
        return None;
    };
    if grouped.aggr_expr.len() != 1 || position != grouped.group_expr.len() {
        return None;
    }
    reusable(source(alias)?).then_some(alias)
}

fn reusable(scan: &TableScan) -> bool {
    scan.fetch.is_none()
        && scan.skip.is_none()
        && source_as_provider(&scan.source).is_ok_and(|p| {
            p.downcast_ref::<ScandalTableProvider>()
                .is_some_and(|p| p.table().is_reusable())
        })
}

fn source(alias: &SubqueryAlias) -> Option<&TableScan> {
    let body = match alias.input.as_ref() {
        LogicalPlan::Projection(p) => p.input.as_ref(),
        input => input,
    };
    let LogicalPlan::Aggregate(grouped) = body else {
        return None;
    };
    if grouped.group_expr.is_empty() || grouped.aggr_expr.is_empty() {
        return None;
    }
    let input = match grouped.input.as_ref() {
        LogicalPlan::Filter(filter) => &filter.input,
        input => input,
    };
    let LogicalPlan::TableScan(scan) = input else {
        return None;
    };
    if scan.fetch.is_some() || scan.skip.is_some() {
        return None;
    }
    Some(scan)
}

// Logical TableScan equality excludes the source and skip. Check the
// actual binding, even for identically named tables in nested scopes.
fn same_body(a: &SubqueryAlias, b: &SubqueryAlias) -> bool {
    a == b
        && source(a)
            .zip(source(b))
            .is_some_and(|(a, b)| Arc::ptr_eq(&a.source, &b.source))
}

fn safe_body(body: &LogicalPlan, aggregate: impl Fn(&AggregateFunction) -> bool) -> Result<bool> {
    let end = body.apply(|plan| {
        if matches!(plan, LogicalPlan::Aggregate(_))
            && plan
                .schema()
                .fields()
                .iter()
                .any(|f| f.data_type().is_floating())
        {
            return Ok(TreeNodeRecursion::Stop);
        }
        plan.apply_expressions(|expr| {
            expr.apply(|node| {
                let safe = match node {
                    Expr::AggregateFunction(f) => aggregate(f),
                    Expr::Column(_)
                    | Expr::Literal(_, _)
                    | Expr::Alias(_)
                    | Expr::BinaryExpr(_)
                    | Expr::Cast(_)
                    | Expr::TryCast(_)
                    | Expr::IsNull(_)
                    | Expr::IsNotNull(_)
                    | Expr::Between(_)
                    | Expr::Not(_)
                    | Expr::Case(_) => true,
                    _ => false,
                };
                Ok(if safe {
                    TreeNodeRecursion::Continue
                } else {
                    TreeNodeRecursion::Stop
                })
            })
        })
    })?;
    Ok(end != TreeNodeRecursion::Stop)
}

fn share(plan: LogicalPlan, alias: SubqueryAlias) -> Result<Transformed<LogicalPlan>> {
    if !safe_body(&alias.input, |f| {
        let fun = f.func.inner();
        fun.is::<Sum>() || fun.is::<Count>() || fun.is::<Max>() || fun.is::<Min>()
    })? {
        return Ok(Transformed::no(plan));
    }
    let matches = |node: &LogicalPlan| matches!(node, LogicalPlan::SubqueryAlias(other) if same_body(&alias, other));
    // The scalar subquery is one consumer. Require another in the main
    // relation, without descending into expressions or other subqueries.
    if !plan.exists(|node| Ok(matches(node)))? {
        return Ok(Transformed::no(plan));
    }

    let id = MaterializedCteId::next();
    let name = alias.alias.to_string();
    let continuation = plan
        .transform_down_with_subqueries(|node| {
            if matches(&node) {
                let scan = MaterializedCteScan::new(id, &name, Arc::clone(node.schema()));
                Ok(Transformed::yes(LogicalPlan::MaterializedCte(
                    MaterializedCtePlan::Scan(scan),
                )))
            } else {
                Ok(Transformed::no(node))
            }
        })?
        .data;
    let cte = MaterializedCte::try_new(
        id,
        name,
        Arc::new(LogicalPlan::SubqueryAlias(alias)),
        Arc::new(continuation),
    )?;
    Ok(Transformed::yes(LogicalPlan::MaterializedCte(
        MaterializedCtePlan::Cte(cte),
    )))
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

// Only accept a simple comparison. Never duplicate a UDF or a
// fallible computation in this transformation.
fn comparison(expr: &Expr) -> bool {
    let Expr::BinaryExpr(expr) = expr else {
        return false;
    };
    matches!(
        expr.op,
        Operator::Eq
            | Operator::NotEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::Lt
            | Operator::LtEq
    ) && matches!(expr.left.as_ref(), Expr::Column(_))
        && matches!(expr.right.as_ref(), Expr::Column(_) | Expr::Literal(_, _))
}
