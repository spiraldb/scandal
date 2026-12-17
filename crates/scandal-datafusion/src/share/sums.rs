//! Feed a qualifying grouped sum directly into the join that consumes it.

use std::sync::Arc;

use arrow_schema::{DataType, FieldRef};
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, JoinType, Result, TableReference};
use datafusion::functions_aggregate::sum::{Sum, sum_udaf};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{
    Accumulator, Aggregate, AggregateUDF, AggregateUDFImpl, Expr, GroupsAccumulator, Join,
    LogicalPlan, Signature, SubqueryAlias, Volatility,
};
use datafusion::optimizer::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

use super::{comparison, equijoin, projected_input, reusable, unalias};

/// Reuse the sum from a grouped IN subquery when the outer query sums
/// the same values over a join on the same key. Register as a logical
/// optimizer rule after decorrelation and projection pruning.
///
/// The join still contributes once per dimension row, including duplicates.
/// Only exact sums are eligible. Decimal plans use a private aggregate
/// expression and are intended for in-process execution.
#[derive(Debug)]
pub struct ReuseGroupedSums;

impl OptimizerRule for ReuseGroupedSums {
    fn name(&self) -> &str {
        "scandal_reuse_grouped_sums"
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
        let replacement = inputs.combine()?;
        if replacement.schema().metadata() == plan.schema().metadata()
            && replacement.schema().iter().eq(plan.schema().iter())
        {
            Ok(Transformed::yes(replacement))
        } else {
            Ok(Transformed::no(plan))
        }
    }
}

fn sum_column(aggregate: &Aggregate) -> Option<&Column> {
    let [measure] = aggregate.aggr_expr.as_slice() else {
        return None;
    };
    let Expr::AggregateFunction(f) = unalias(measure) else {
        return None;
    };
    let [Expr::Column(c)] = f.params.args.as_slice() else {
        return None;
    };
    (f.func.inner().is::<Sum>()
        && !f.params.distinct
        && f.params.filter.is_none()
        && f.params.order_by.is_empty()
        && f.params.null_treatment.is_none())
    .then_some(c)
}

struct Inputs<'a> {
    outer: &'a Aggregate,
    semi: &'a Join,
    dimension: &'a Arc<LogicalPlan>,
    qualified: &'a Arc<LogicalPlan>,
    alias: &'a TableReference,
}

impl<'a> Inputs<'a> {
    fn match_plan(plan: &'a LogicalPlan) -> Option<Self> {
        let LogicalPlan::Aggregate(outer) = plan else {
            return None;
        };
        let LogicalPlan::Join(semi) = outer.input.as_ref() else {
            return None;
        };
        let (dim_key, qualified_key) = equijoin(semi, JoinType::LeftSemi)?;
        let LogicalPlan::Join(join) = projected_input(&semi.left)?.as_ref() else {
            return None;
        };
        let (left, right) = equijoin(join, JoinType::Inner)?;
        let (dimension, fact, key) = if dim_key == left {
            (&join.left, &join.right, right)
        } else if dim_key == right {
            (&join.right, &join.left, left)
        } else {
            return None;
        };
        let LogicalPlan::TableScan(raw) = fact.as_ref() else {
            return None;
        };
        // Removing the raw join is only valid if all other outputs and
        // grouping columns come from the untouched dimension input.
        let value = sum_column(outer)?;
        if semi.filter.is_some()
            || join.filter.is_some()
            || dim_key.relation.is_none()
            || key.relation.is_none()
            || !dimension.schema().has_column(dim_key)
            || fact.schema().is_column_from_schema(dim_key)
            || !fact.schema().has_column(key)
            || dimension.schema().is_column_from_schema(key)
            || value.relation.is_none()
            || !fact.schema().has_column(value)
            || dimension.schema().is_column_from_schema(value)
            || outer.group_expr.is_empty()
            || !outer.group_expr.iter().all(|e| {
                matches!(e, Expr::Column(c)
                    if c.relation.is_some()
                    && dimension.schema().has_column(c)
                    && !fact.schema().is_column_from_schema(c))
            })
        {
            return None;
        }

        let LogicalPlan::SubqueryAlias(alias) = semi.right.as_ref() else {
            return None;
        };
        let LogicalPlan::Projection(keys) = alias.input.as_ref() else {
            return None;
        };
        let LogicalPlan::Filter(having) = keys.input.as_ref() else {
            return None;
        };
        let LogicalPlan::Aggregate(grouped) = having.input.as_ref() else {
            return None;
        };
        let LogicalPlan::TableScan(source) = grouped.input.as_ref() else {
            return None;
        };
        if !matches!(keys.expr.as_slice(), [Expr::Column(c)] if c == key)
            || qualified_key.relation.as_ref() != Some(&alias.alias)
            || !alias.schema.has_column(qualified_key)
            || dimension
                .schema()
                .iter()
                .any(|(q, _)| q.is_none_or(|q| q.resolved_eq(&alias.alias)))
            || !matches!(grouped.group_expr.as_slice(), [Expr::Column(c)] if c == key)
            || sum_column(grouped)? != value
            || !comparison(&having.predicate)
            || !Arc::ptr_eq(&raw.source, &source.source)
            || raw.table_name != source.table_name
            || !raw.filters.is_empty()
            || !source.filters.is_empty()
            || !reusable(raw)
            || !reusable(source)
            || !matches!(
                grouped.schema.field(1).data_type(),
                DataType::Int64 | DataType::UInt64 | DataType::Decimal128(_, _)
            )
        {
            return None;
        }
        Some(Self {
            outer,
            semi,
            dimension,
            qualified: &keys.input,
            alias: &alias.alias,
        })
    }

    fn combine(&self) -> Result<LogicalPlan> {
        // Keep the original HAVING filter and expose its second column
        // alongside the key. No assumption of dimension uniqueness is needed.
        let alias = SubqueryAlias::try_new(Arc::clone(self.qualified), self.alias.clone())?;
        let total = Expr::Column(Column::from(alias.schema.qualified_field(1)));
        let ty = alias.schema.field(1).data_type();
        let merge = if matches!(ty, DataType::Decimal128(_, _)) {
            MergeSum::expr(ty, total)
        } else {
            sum_udaf().call(vec![total])
        };
        let joined = Join::try_new(
            Arc::clone(self.dimension),
            Arc::new(LogicalPlan::SubqueryAlias(alias)),
            self.semi.on.clone(),
            None,
            JoinType::Inner,
            self.semi.join_constraint,
            self.semi.null_equality,
            false,
        )?;
        let name = self.outer.schema.field(self.outer.group_expr.len()).name();
        Ok(LogicalPlan::Aggregate(Aggregate::try_new(
            Arc::new(LogicalPlan::Join(joined)),
            self.outer.group_expr.clone(),
            vec![merge.alias(name)],
        )?))
    }
}

// DataFusion widens decimal SUM by ten digits. Partial totals already
// have that widened type. Use its SUM accumulators at the existing state
// precision so merging neither widens again nor needs a narrowing cast.
#[derive(Debug, PartialEq, Eq, Hash)]
struct MergeSum(Signature);

impl MergeSum {
    fn expr(ty: &DataType, total: Expr) -> Expr {
        let signature = Signature::exact(vec![ty.clone()], Volatility::Immutable);
        AggregateUDF::from(Self(signature)).call(vec![total])
    }
}

impl AggregateUDFImpl for MergeSum {
    fn name(&self) -> &str {
        "scandal_merge_sum"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(args[0].clone())
    }
    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        sum_udaf().accumulator(args)
    }
    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        sum_udaf().state_fields(args)
    }
    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        sum_udaf().groups_accumulator_supported(args)
    }
    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        sum_udaf().create_groups_accumulator(args)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::cast::AsArray;
    use arrow_array::types::Decimal128Type;
    use arrow_array::{Array, ArrayRef, Decimal128Array, Int64Array, RecordBatch};
    use datafusion::common::Result;
    use datafusion::prelude::{SessionContext, col};

    use super::MergeSum;

    #[tokio::test]
    async fn decimal_partials_merge_without_a_checked_cast() -> Result<()> {
        // Both inputs fit precision 25. Like the ordinary grouped SUM
        // accumulator, preserve the raw total even if it has 26 digits.
        let partial = 6 * 10_i128.pow(24);
        let sums = Decimal128Array::from(vec![partial, partial]).with_precision_and_scale(25, 2)?;
        let merge = MergeSum::expr(sums.data_type(), col("s"));
        let batch = RecordBatch::try_from_iter([
            ("k", Arc::new(Int64Array::from(vec![1, 1])) as ArrayRef),
            ("s", Arc::new(sums) as ArrayRef),
        ])?;
        let results = SessionContext::new()
            .read_batch(batch)?
            .aggregate(vec![col("k")], vec![merge])?
            .collect()
            .await?;
        let batch = results
            .iter()
            .find(|b| b.num_rows() > 0)
            .ok_or_else(|| datafusion::common::internal_datafusion_err!("missing group"))?;
        let total = batch.column(1).as_primitive::<Decimal128Type>();
        assert_eq!(total.precision(), 25);
        assert_eq!(total.scale(), 2);
        assert_eq!(total.value(0), 2 * partial);
        Ok(())
    }
}
