//! Combine two existence checks over different subsets of the same source.

use std::sync::Arc;

use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, ExprSchema, JoinType, Result, TableReference};
use datafusion::functions_aggregate::expr_fn::{max, min};
use datafusion::logical_expr::{
    Expr, ExprFunctionExt, Join, LogicalPlan, LogicalPlanBuilder, Operator, TableScan,
};
use datafusion::optimizer::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

use super::{equijoin, reusable};

/// Combine EXISTS over a key with NOT EXISTS over a filtered subset, both
/// testing for a value different from the candidate's. Per-key extrema of
/// the full and filtered sets answer both questions with one source scan.
///
/// Register with `SessionStateBuilder::with_optimizer_rule` after decorrelation.
/// This trades a scan and a join for grouped state. Prefer it for selective
/// candidates whose key filter can reach the scan through the aggregation.
#[derive(Debug)]
pub struct ShareExistenceChecks;

impl OptimizerRule for ShareExistenceChecks {
    fn name(&self) -> &str {
        "scandal_share_existence_checks"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Join(anti) = &plan else {
            return Ok(Transformed::no(plan));
        };
        let LogicalPlan::Join(semi) = anti.left.as_ref() else {
            return Ok(Transformed::no(plan));
        };
        let Some(all) = Check::from_join(semi, JoinType::LeftSemi) else {
            return Ok(Transformed::no(plan));
        };
        let Some(subset) = Check::from_join(anti, JoinType::LeftAnti) else {
            return Ok(Transformed::no(plan));
        };
        let Some(predicate) = subset.predicate else {
            return Ok(Transformed::no(plan));
        };
        if all.predicate.is_some()
            || all.left_key != subset.left_key
            || all.left_value != subset.left_value
            || !Arc::ptr_eq(&all.scan.source, &subset.scan.source)
            || all.key != subset.key
            || all.value != subset.value
            || !reusable(all.scan)
            || !reusable(subset.scan)
        {
            return Ok(Transformed::no(plan));
        }
        let alias = TableReference::bare(config.alias_generator().next("__scandal_bounds"));
        if semi
            .left
            .schema()
            .iter()
            .any(|(q, _)| q.is_some_and(|q| q.resolved_eq(&alias)))
        {
            return Ok(Transformed::no(plan));
        }
        subset.combine(semi, predicate, alias).map(Transformed::yes)
    }
}

struct Check<'a> {
    left_key: &'a Column,
    left_value: &'a Column,
    scan: &'a TableScan,
    key: Column,
    value: Column,
    predicate: Option<&'a Expr>,
}

impl<'a> Check<'a> {
    fn from_join(join: &'a Join, kind: JoinType) -> Option<Self> {
        let (left_key, right_key) = equijoin(join, kind)?;
        let Expr::BinaryExpr(test) = join.filter.as_ref()? else {
            return None;
        };
        let (Expr::Column(a), Expr::Column(b)) = (test.left.as_ref(), test.right.as_ref()) else {
            return None;
        };
        let (left_value, right_value) = if join.left.schema().has_column(a) {
            (a, b)
        } else {
            (b, a)
        };
        // An unqualified candidate name could also resolve to a generated
        // aggregate column once the right input is replaced.
        if test.op != Operator::NotEq
            || left_value.relation.is_none()
            || left_key.relation.is_none()
            || !join.left.schema().has_column(left_value)
            || join.left.schema().has_column(right_value)
            || join.right.schema().has_column(left_value)
        {
            return None;
        }

        // Follow both columns by position through aliases and plain
        // projections. Equal output names alone do not prove equal inputs.
        let mut input = join.right.as_ref();
        let mut key = input.schema().index_of_column(right_key).ok()?;
        let mut value = input.schema().index_of_column(right_value).ok()?;
        let mut predicate = None;
        loop {
            input = match input {
                LogicalPlan::SubqueryAlias(alias) if predicate.is_none() => &alias.input,
                LogicalPlan::Projection(p) if predicate.is_none() => {
                    if !p.expr.iter().all(|expr| matches!(expr, Expr::Column(_))) {
                        return None;
                    }
                    let source = |index| {
                        let Expr::Column(c) = p.expr.get(index)? else {
                            return None;
                        };
                        p.input.schema().index_of_column(c).ok()
                    };
                    key = source(key)?;
                    value = source(value)?;
                    &p.input
                }
                LogicalPlan::Filter(f) if predicate.is_none() && comparison(&f.predicate) => {
                    predicate = Some(&f.predicate);
                    &f.input
                }
                LogicalPlan::TableScan(scan) if scan.filters.is_empty() => {
                    let columns = scan.projected_schema.columns();
                    let key = columns.get(key)?.clone();
                    let value = columns.get(value)?.clone();
                    let ty = scan
                        .projected_schema
                        .field_from_column(&value)
                        .ok()?
                        .data_type();
                    if !ty.is_integer()
                        || join
                            .left
                            .schema()
                            .field_from_column(left_value)
                            .ok()?
                            .data_type()
                            != ty
                    {
                        return None;
                    }
                    return Some(Self {
                        left_key,
                        left_value,
                        scan,
                        key,
                        value,
                        predicate,
                    });
                }
                _ => return None,
            };
        }
    }

    fn combine(&self, semi: &Join, predicate: &Expr, alias: TableReference) -> Result<LogicalPlan> {
        let value = Expr::Column(self.value.clone());
        let bounds = LogicalPlanBuilder::from(LogicalPlan::TableScan(self.scan.clone()))
            .aggregate(
                [Expr::Column(self.key.clone()).alias("key")],
                [
                    min(value.clone()).alias("lo"),
                    max(value.clone()).alias("hi"),
                    min(value.clone())
                        .filter(predicate.clone())
                        .build()?
                        .alias("subset_lo"),
                    max(value)
                        .filter(predicate.clone())
                        .build()?
                        .alias("subset_hi"),
                ],
            )?
            .alias(alias.clone())?
            .build()?;
        let field = |name: &str| Expr::Column(Column::new(Some(alias.clone()), name));
        let candidate = Expr::Column(self.left_value.clone());
        // MIN and MAX ignore NULL, as does a <> join predicate. If
        // the candidate is NULL, the first condition cannot be true.
        let different = field("lo")
            .not_eq(candidate.clone())
            .or(field("hi").not_eq(candidate.clone()));
        let none_different = field("subset_lo").is_null().or(field("subset_lo")
            .eq(candidate.clone())
            .and(field("subset_hi").eq(candidate)));
        Ok(LogicalPlan::Join(Join {
            right: Arc::new(bounds),
            on: vec![(Expr::Column(self.left_key.clone()), field("key"))],
            filter: Some(different.and(none_different)),
            ..semi.clone()
        }))
    }
}

// Filtering moves inside two aggregates. Never duplicate a UDF or a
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
