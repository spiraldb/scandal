//! Reduce a many-side input before joining it to the rows being counted.

use std::sync::Arc;

use datafusion::common::tree_node::Transformed;
use datafusion::common::{
    Column, ExprSchema, JoinConstraint, JoinType, NullEquality, Result, TableReference,
};
use datafusion::datasource::{TableProvider, source_as_provider};
use datafusion::functions::core::expr_fn::coalesce;
use datafusion::functions_aggregate::count::Count;
use datafusion::functions_aggregate::expr_fn::sum;
use datafusion::logical_expr::{Expr, Join, LogicalPlan, LogicalPlanBuilder, TableScan};
use datafusion::optimizer::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::prelude::lit;

use crate::dimensions::{plain_columns, scandal_scan};

/// Count matches by key before a left join. Opt in for many-to-one
/// distributions where the counted side contains many rows per key.
/// The final SUM accounts for repeated keys in the preserved input.
#[derive(Debug)]
pub struct PreaggregateJoinCounts {
    accepts: fn(&TableScan) -> bool,
}

/// The original rule for Scandal tables.
#[allow(
    non_upper_case_globals,
    reason = "Preserve the unit constructor for callers."
)]
pub const PreaggregateJoinCounts: PreaggregateJoinCounts = PreaggregateJoinCounts {
    accepts: scandal_scan,
};

impl PreaggregateJoinCounts {
    /// Restrict the counted input to a provider supporting grouped counts.
    pub const fn for_provider<T: TableProvider + 'static>() -> Self {
        Self {
            accepts: |scan| {
                source_as_provider(&scan.source)
                    .is_ok_and(|provider| provider.downcast_ref::<T>().is_some())
            },
        }
    }
}

impl OptimizerRule for PreaggregateJoinCounts {
    fn name(&self) -> &str {
        "scandal_preaggregate_join_counts"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        Ok(match reduce(&plan, config, self.accepts) {
            Some(next) => Transformed::yes(next),
            None => Transformed::no(plan),
        })
    }
}

fn reduce(
    plan: &LogicalPlan,
    config: &dyn OptimizerConfig,
    accepts: fn(&TableScan) -> bool,
) -> Option<LogicalPlan> {
    let LogicalPlan::Aggregate(agg) = plan else {
        return None;
    };
    let [Expr::Column(group)] = agg.group_expr.as_slice() else {
        return None;
    };
    let [Expr::AggregateFunction(count)] = agg.aggr_expr.as_slice() else {
        return None;
    };
    let [Expr::Column(value)] = count.params.args.as_slice() else {
        return None;
    };
    if !count.func.inner().is::<Count>()
        || count.params.distinct
        || count.params.filter.is_some()
        || !count.params.order_by.is_empty()
        || count.params.null_treatment.is_some()
    {
        return None;
    }
    let input = match agg.input.as_ref() {
        LogicalPlan::Projection(p) if plain_columns(p) => p.input.as_ref(),
        input => input,
    };
    let LogicalPlan::Join(join) = input else {
        return None;
    };
    let [(Expr::Column(left), Expr::Column(right))] = join.on.as_slice() else {
        return None;
    };
    let right_type = join
        .right
        .schema()
        .field_from_column(right)
        .ok()?
        .data_type();
    if join.join_type != JoinType::Left
        || join.join_constraint != JoinConstraint::On
        || join.null_aware
        || join.null_equality != NullEquality::NullEqualsNothing
        || join.filter.is_some()
        || left != group
        || [left, right, value].iter().any(|c| c.relation.is_none())
        || !join.right.schema().has_column(value)
        || join.left.schema().has_column(value)
        || !right_type.is_integer()
        || join.left.schema().field_from_column(left).ok()?.data_type() != right_type
        || !scan_input(&join.right, accepts)
    {
        return None;
    }
    let alias = TableReference::bare(config.alias_generator().next("__scandal_counts"));
    if join
        .left
        .schema()
        .iter()
        .any(|(q, _)| q.is_some_and(|q| q.resolved_eq(&alias)))
    {
        return None;
    }
    let totals = LogicalPlanBuilder::from(Arc::clone(&join.right))
        .aggregate(
            [Expr::Column(right.clone()).alias("key")],
            [agg.aggr_expr[0].clone().alias("n")],
        )
        .ok()?
        .alias(alias.clone())
        .ok()?
        .build()
        .ok()?;
    let field = |name: &str| Expr::Column(Column::new(Some(alias.clone()), name));
    let joined = Join::try_new(
        Arc::clone(&join.left),
        Arc::new(totals),
        vec![(Expr::Column(left.clone()), field("key"))],
        None,
        JoinType::Left,
        JoinConstraint::On,
        NullEquality::NullEqualsNothing,
        false,
    )
    .ok()?;
    // Each unmatched left row has a null partial count. A group with
    // only unmatched rows must still return COUNT's non-null zero.
    let summed = LogicalPlanBuilder::from(LogicalPlan::Join(joined))
        .aggregate(agg.group_expr.clone(), [sum(field("n"))])
        .ok()?
        .build()
        .ok()?;
    let total = Expr::Column(Column::from(summed.schema().qualified_field(1)));
    let count = coalesce(vec![total, lit(0_i64)]).alias(agg.schema.field(1).name());
    let result = LogicalPlanBuilder::from(summed)
        .project([Expr::Column(left.clone()), count])
        .ok()?
        .build()
        .ok()?;
    (result.schema().as_arrow() == agg.schema.as_arrow()
        && result.schema().columns() == agg.schema.columns())
    .then_some(result)
}

fn scan_input(mut plan: &LogicalPlan, accepts: fn(&TableScan) -> bool) -> bool {
    loop {
        plan = match plan {
            LogicalPlan::Projection(p) if plain_columns(p) => &p.input,
            LogicalPlan::Filter(f) => &f.input,
            LogicalPlan::SubqueryAlias(a) => &a.input,
            LogicalPlan::TableScan(scan) => {
                return scan.fetch.is_none() && scan.skip.is_none() && accepts(scan);
            }
            _ => return false,
        };
    }
}
