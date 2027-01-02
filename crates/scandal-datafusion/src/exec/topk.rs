//! Restrict a global sort's input. Keep both the sort and its fetch.
use std::sync::Arc;

use crate::expr::convert_table_expr;
use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_expr::PhysicalSortExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use scandal::plan::FloatOrder;
use scandal::scan::OrderKey;

use super::{
    Column, ExecutionPlan, ProjectionExec, ScanEmit, ScandalExec, TopN,
    remap_physical_expr_to_table,
};

type Plan = Arc<dyn ExecutionPlan>;

#[derive(Debug)]
pub(crate) enum PushTopN {
    Rows,
    Groups,
}

fn replace(plan: &Plan, child: Plan) -> Result<Plan> {
    Arc::clone(plan).replace_children(
        vec![child],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
}

fn unproject(keys: &mut [PhysicalSortExpr], projection: &ProjectionExec) -> Result<()> {
    for key in keys {
        key.expr = Arc::clone(&key.expr)
            .transform_up(|expr| {
                if let Some(col) = expr.downcast_ref::<Column>() {
                    return Ok(Transformed::yes(Arc::clone(
                        &projection.expr()[col.index()].expr,
                    )));
                }
                Ok(Transformed::no(expr))
            })?
            .data;
    }
    Ok(())
}

fn attach(
    plan: &Plan,
    keys: &mut [PhysicalSortExpr],
    fetch: usize,
    sort_dynamic_ids: &[u64],
    rule: &PushTopN,
    mut merged: bool,
) -> Result<Option<Plan>> {
    if plan.fetch().is_some() {
        return Ok(None);
    }
    if let Some(scan) = plan.downcast_ref::<ScandalExec>() {
        if scan.positioned()
            || scan.limit.is_some()
            || scan.skip != 0
            || scan.top_n.is_some()
            || (!merged && !scan.dynamic.is_empty())
            || scan.filters.iter().any(|p| p.has_residual())
        {
            return Ok(None);
        }
        match &scan.emit {
            ScanEmit::GroupBy(group) if merged && scan.aggregate_rows.is_none() => {
                let dtype = scan.table.0.plan.dtype();
                let prefix = keys
                    .iter()
                    .map_while(|key| {
                        let col = key.expr.downcast_ref::<Column>()?;
                        let expr = group.key_exprs().get(col.index())?.bind(dtype).ok()?;
                        let field = OrderKey {
                            expr,
                            descending: key.options.descending,
                            nulls_first: key.options.nulls_first,
                        };
                        field.supported().then_some(field)
                    })
                    .collect::<Vec<_>>();
                if prefix.is_empty() {
                    return Ok(None);
                }
                if scan.dynamic.iter().any(|e| {
                    e.expression_id()
                        .is_none_or(|id| !sort_dynamic_ids.contains(&id))
                }) {
                    return Ok(None);
                }
                let mut next = scan.fresh();
                // FilterPushdown(Post) already forwarded the sort's own
                // dynamic bound through the final merge. Only the scan
                // should supply a cutoff while observing partial groups.
                next.dynamic.clear();
                next.top_n = Some(TopN {
                    keys: prefix,
                    complete: false,
                    float_order: FloatOrder::TotalOrder,
                    limit: fetch as u64,
                    offset: 0,
                });
                return Ok(Some(Arc::new(next)));
            }
            _ if matches!(rule, PushTopN::Groups) => return Ok(None),
            ScanEmit::Columns => {}
            ScanEmit::Project(p) => unproject(keys, p.df_projection())?,
            _ => return Ok(None),
        }
        let table = &scan.table.0;
        let mut prefix = vec![];
        for key in keys.iter() {
            let Some(expr) =
                remap_physical_expr_to_table(&key.expr, &scan.projection, &table.schema)
                    .and_then(|expr| {
                        convert_table_expr(&expr, &table.schema, &table.session)
                            .ok()
                            .flatten()
                    })
                    .and_then(|expr| expr.bind(table.plan.dtype()).ok())
            else {
                break;
            };
            let field = OrderKey {
                expr,
                descending: key.options.descending,
                nulls_first: key.options.nulls_first,
            };
            if !field.supported() {
                break;
            }
            prefix.push(field);
        }
        if prefix.is_empty() {
            return Ok(None);
        }
        let mut next = scan.fresh();
        next.top_n = Some(TopN {
            complete: prefix.len() == keys.len(),
            keys: prefix,
            float_order: FloatOrder::TotalOrder,
            // DataFusion includes the offset in the physical sort's fetch.
            limit: fetch as u64,
            offset: 0,
        });
        return Ok(Some(Arc::new(next)));
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        if matches!(rule, PushTopN::Groups)
            && projection.expr().iter().any(|e| !e.expr.is::<Column>())
        {
            return Ok(None);
        }
        unproject(keys, projection)?;
    } else if let Some(agg) = plan.downcast_ref::<AggregateExec>() {
        let group = agg.group_expr();
        if !matches!(rule, PushTopN::Groups)
            || merged
            || !matches!(
                agg.mode(),
                AggregateMode::Final | AggregateMode::FinalPartitioned
            )
            || group.has_grouping_set()
            || group.expr().is_empty()
            || group
                .expr()
                .iter()
                .enumerate()
                .any(|(i, (expr, _))| expr.downcast_ref::<Column>().is_none_or(|c| c.index() != i))
        {
            return Ok(None);
        }
        // A trailing expression still runs in the host. Omitting a group
        // could otherwise suppress its error.
        if keys.iter().any(|key| !key.expr.is::<Column>()) {
            return Ok(None);
        }
        merged = true;
    } else if !plan.is::<CoalescePartitionsExec>()
        && !plan.is::<RepartitionExec>()
        && !matches!(plan.name(), "CooperativeExec" | "BufferExec")
    {
        // In particular a residual filter must see every input.
        return Ok(None);
    }
    attach(
        plan.children()[0],
        keys,
        fetch,
        sort_dynamic_ids,
        rule,
        merged,
    )?
        .map(|c| replace(plan, c))
        .transpose()
}

fn push(plan: &Plan, global: Option<usize>, rule: &PushTopN) -> Result<Option<Plan>> {
    let child = if let Some(sort) = plan.downcast_ref::<SortExec>() {
        let Some(fetch) = sort.fetch() else {
            return Ok(None);
        };
        // A local fetch alone promises k rows per partition.
        if global.is_none() && sort.properties().partitioning.partition_count() != 1 {
            return Ok(None);
        }
        if global.is_some_and(|k| k > fetch) {
            return Ok(None);
        }
        let sort_dynamic_ids: Vec<_> = sort
            .dynamic_expressions_produced()
            .iter()
            .filter_map(|e| e.expression_id())
            .collect();
        let mut keys = sort.expr().iter().cloned().collect::<Vec<_>>();
        attach(
            sort.input(),
            &mut keys,
            global.unwrap_or(fetch),
            &sort_dynamic_ids,
            rule,
            false,
        )?
    } else if global.is_some()
        && plan.fetch().is_none()
        && (plan
            .downcast_ref::<ProjectionExec>()
            .is_some_and(|projection| projection.expr().iter().all(|e| e.expr.is::<Column>()))
            || matches!(plan.name(), "CooperativeExec" | "BufferExec"))
    {
        push(plan.children()[0], global, rule)?
    } else {
        return Ok(None);
    };
    child.map(|c| replace(plan, c)).transpose()
}

impl PhysicalOptimizerRule for PushTopN {
    fn optimize(&self, plan: Plan, _: &ConfigOptions) -> Result<Plan> {
        Ok(plan
            .transform_up(|node| {
                if let Some(merge) = node.downcast_ref::<SortPreservingMergeExec>()
                    && let Some(k) = merge.fetch()
                    && let Some(child) = push(merge.input(), Some(k), self)?
                {
                    return Ok(Transformed::yes(replace(&node, child)?));
                }
                Ok(match push(&node, None, self)? {
                    Some(plan) => Transformed::yes(plan),
                    None => Transformed::no(node),
                })
            })?
            .data)
    }

    fn name(&self) -> &'static str {
        match self {
            Self::Rows => "scandal_topn",
            Self::Groups => "scandal_group_topn",
        }
    }
    fn schema_check(&self) -> bool {
        true
    }
}
