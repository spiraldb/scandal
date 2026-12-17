//! Move a selective lookup before a join that would multiply its input.

use std::sync::Arc;

use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, JoinConstraint, JoinType, NullEquality, Result};
use datafusion::datasource::source_as_provider;
use datafusion::logical_expr::{Expr, Join, LogicalPlan, Operator, Projection};
use datafusion::optimizer::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

use crate::ScandalTableProvider;

/// Join a filtered dimension to its source before joining other tables.
/// This lets DataFusion propagate the resulting key set to a Scandal scan.
///
/// Opt in with `SessionStateBuilder::with_optimizer_rule` when equality
/// filters on dimension attributes are selective. A nonunique dimension
/// can increase intermediate cardinality. Its multiplicity is preserved.
#[derive(Debug)]
pub struct PushDownFilteredDimensions;

impl OptimizerRule for PushDownFilteredDimensions {
    fn name(&self) -> &str {
        "scandal_push_down_filtered_dimensions"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        Ok(match rewrite(&plan) {
            Some(result) => Transformed::yes(result),
            None => Transformed::no(plan),
        })
    }
}

fn rewrite(plan: &LogicalPlan) -> Option<LogicalPlan> {
    let LogicalPlan::Projection(output) = plan else {
        return None;
    };
    let LogicalPlan::Join(lookup) = output.input.as_ref() else {
        return None;
    };
    let key = inner_left_key(lookup)?;
    // Only the row multiplicity of the dimension is observable. Moving the
    // join does not need to carry any new columns through the projections.
    if !filtered_lookup(&lookup.right)
        || !plain_columns(output)
        || !output
            .schema
            .columns()
            .iter()
            .all(|c| lookup.left.schema().has_column(c))
    {
        return None;
    }
    let input = insert_lookup(&lookup.left, lookup, key)?;
    reproject(output, input)
}

// Walk only the left spine of column equijoins. Rebuild the schemas since
// duplicate matches can invalidate a functional dependency of the input.
fn insert_lookup(plan: &LogicalPlan, lookup: &Join, key: &Column) -> Option<LogicalPlan> {
    if !plan.schema().has_column(key) {
        return None;
    }
    match plan {
        LogicalPlan::Projection(p) if plain_columns(p) => {
            let child = insert_lookup(&p.input, lookup, key)?;
            reproject(p, child)
        }
        LogicalPlan::Join(join) => {
            inner_left_key(join)?;
            let left = if source(&join.left, false) {
                // Never swap two competing filtered lookups at the same
                // input. In particular a second optimizer pass is stable.
                if filtered_lookup(&join.right) || !join.left.schema().has_column(key) {
                    return None;
                }
                let joined = with_left(lookup, Arc::clone(&join.left))?;
                let columns = join
                    .left
                    .schema()
                    .columns()
                    .into_iter()
                    .map(Expr::Column)
                    .collect();
                LogicalPlan::Projection(Projection::try_new(columns, Arc::new(joined)).ok()?)
            } else {
                insert_lookup(&join.left, lookup, key)?
            };
            with_left(join, Arc::new(left))
        }
        _ => None,
    }
}

fn reproject(p: &Projection, input: LogicalPlan) -> Option<LogicalPlan> {
    let next = Projection::try_new(p.expr.clone(), Arc::new(input)).ok()?;
    // Joining in another order can change which input supplies schema metadata.
    (next.schema.as_arrow() == p.schema.as_arrow() && next.schema.columns() == p.schema.columns())
        .then_some(LogicalPlan::Projection(next))
}

fn with_left(join: &Join, left: Arc<LogicalPlan>) -> Option<LogicalPlan> {
    Join::try_new(
        left,
        Arc::clone(&join.right),
        join.on.clone(),
        None,
        JoinType::Inner,
        JoinConstraint::On,
        NullEquality::NullEqualsNothing,
        false,
    )
    .ok()
    .map(LogicalPlan::Join)
}

fn inner_left_key(join: &Join) -> Option<&Column> {
    let [(Expr::Column(left), Expr::Column(right))] = join.on.as_slice() else {
        return None;
    };
    (join.join_type == JoinType::Inner
        && join.join_constraint == JoinConstraint::On
        && !join.null_aware
        && join.null_equality == NullEquality::NullEqualsNothing
        && join.filter.is_none()
        && left.relation.is_some()
        && right.relation.is_some())
    .then_some(left)
}

pub(super) fn plain_columns(p: &Projection) -> bool {
    p.expr.iter().zip(p.schema.iter()).all(|(expr, (relation, field))| {
        matches!(expr, Expr::Column(c) if relation.is_some() && c.relation.as_ref() == relation && &c.name == field.name())
    })
}

fn filtered_lookup(plan: &LogicalPlan) -> bool {
    plan.schema().fields().len() == 1 && source(plan, true)
}

fn source(mut plan: &LogicalPlan, mut filtered: bool) -> bool {
    loop {
        plan = match plan {
            LogicalPlan::SubqueryAlias(alias) => &alias.input,
            LogicalPlan::Projection(p) if plain_columns(p) => &p.input,
            LogicalPlan::Filter(f) if filtered && equality(&f.predicate) => {
                if let LogicalPlan::TableScan(scan) = f.input.as_ref()
                    && scan.filters.iter().all(|e| e == &f.predicate)
                {
                    return scandal_scan(scan);
                }
                filtered = false;
                &f.input
            }
            LogicalPlan::TableScan(scan) => {
                let matches = if filtered {
                    matches!(scan.filters.as_slice(), [predicate] if equality(predicate))
                } else {
                    scan.filters.is_empty()
                };
                return matches && scandal_scan(scan);
            }
            _ => return false,
        }
    }
}

pub(super) fn scandal_scan(scan: &datafusion::logical_expr::TableScan) -> bool {
    scan.fetch.is_none()
        && scan.skip.is_none()
        && source_as_provider(&scan.source)
            .is_ok_and(|provider| provider.downcast_ref::<ScandalTableProvider>().is_some())
}

fn equality(expr: &Expr) -> bool {
    matches!(expr, Expr::BinaryExpr(test) if test.op == Operator::Eq
        && matches!((test.left.as_ref(), test.right.as_ref()),
            (Expr::Column(_), Expr::Literal(v, _)) | (Expr::Literal(v, _), Expr::Column(_)) if !v.is_null()))
}
