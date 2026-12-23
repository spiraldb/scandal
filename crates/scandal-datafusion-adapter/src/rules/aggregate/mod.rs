//! Format-agnostic aggregate, `DISTINCT`, and dictionary `GROUP BY` pushdown rule
//! ([`AggregatePushdownRule`]) over [`ScandalExec`].

mod grouped;
mod lowering;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use datafusion::common::Result as DFResult;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};

use arrow_schema::Schema;

use self::grouped::try_rewrite_grouped_aggregate;
use self::lowering::{AggOutput, extract_scandal_with_proj_exprs, try_lower_aggs_full};
use super::{downcast_plan, peel_coop};
use crate::agg_exec::{ScandalAggExec, ScandalAggExpr};

/// Rewrites ungrouped `AggregateExec` (`COUNT(*)`, `COUNT(expr)`, `MIN(expr)`, `MAX(expr)`,
/// `SUM(expr)`, `AVG(expr)`) over [`ScandalExec`](crate::ScandalExec) directly onto
/// [`ScandalAggExec`], and `DISTINCT` / `GROUP BY` onto
/// [`ScandalGroupByExec`](crate::ScandalGroupByExec). Ungrouped `COUNT(DISTINCT i64_column)`
/// sends bounded partial states to DataFusion for the final union, even on one partition.
#[derive(Debug, Default, Clone)]
pub struct AggregatePushdownRule;

impl AggregatePushdownRule {
    /// Creates a new [`AggregatePushdownRule`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl PhysicalOptimizerRule for AggregatePushdownRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let transformed = plan.transform_down_up(preserve_fetched_partials, |node| {
            let Some(agg_exec) = downcast_plan::<AggregateExec>(&node) else {
                return Ok(Transformed::no(node));
            };
            if agg_exec.filter_expr().iter().any(Option::is_some) || agg_exec.fetch().is_some() {
                return Ok(Transformed::no(node));
            }
            if !agg_exec.group_expr().is_true_no_grouping() {
                return match try_rewrite_grouped_aggregate(agg_exec)? {
                    Some(rewritten) => Ok(Transformed::yes(rewritten)),
                    None => Ok(Transformed::no(node)),
                };
            }
            if agg_exec.aggr_expr().is_empty() {
                return Ok(Transformed::no(node));
            }

            match *agg_exec.mode() {
                // Multi-partition canonical shape:
                // `AggregateExec(Final) -> CoalescePartitionsExec -> AggregateExec(Partial) | ScandalAggExec(Partial)`
                AggregateMode::Final => {
                    if agg_exec.aggr_expr().iter().any(|agg| agg.is_distinct()) {
                        if agg_exec.input().properties().partitioning.partition_count() == 1
                            && let Some(input) = stream_into_final(agg_exec.input(), agg_exec)?
                        {
                            return Ok(Transformed::yes(node.replace_children(
                                vec![input],
                                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                            )?));
                        }
                        return Ok(Transformed::no(node));
                    }
                    let mid = peel_coop(agg_exec.input());
                    if mid.fetch().is_some()
                        || downcast_plan::<CoalescePartitionsExec>(&mid).is_none()
                    {
                        return Ok(Transformed::no(node));
                    }
                    let mid_children = mid.children();
                    let Some(child0) = mid_children.first().copied() else {
                        return Ok(Transformed::no(node));
                    };
                    let inner = peel_coop(child0);
                    // Case A: `AggregateExec(Partial)` was already rewritten to `ScandalAggExec(Partial)`
                    // by the bottom-up walk — collapse the outer `Final -> CoalescePartitionsExec` only
                    // when single-partition; multi-partition plans keep `Final -> Coalesce -> ScandalAggExec(Partial)`.
                    if let Some(scandal_agg) = downcast_plan::<ScandalAggExec>(&inner)
                        && scandal_agg.output_partitions() <= 1
                        && !scandal_agg.streams_partials()
                        && scandal_agg.aggs().len() == agg_exec.aggr_expr().len()
                        && scandal_agg
                            .aggs()
                            .iter()
                            .zip(agg_exec.aggr_expr())
                            .all(|(state, consumer)| state.matches_final(consumer))
                    {
                        let single_aggs: Vec<ScandalAggExpr> = scandal_agg
                            .aggs()
                            .iter()
                            .cloned()
                            .map(ScandalAggExpr::into_single_mode)
                            .collect();
                        let expected_cols: usize = single_aggs
                            .iter()
                            .map(|a| match a {
                                ScandalAggExpr::AvgPartial { .. } => 2,
                                _ => 1,
                            })
                            .sum();
                        if expected_cols == agg_exec.schema().fields().len() {
                            let collapsed = ScandalAggExec::new(
                                Arc::clone(scandal_agg.source()),
                                AggregateMode::Single,
                                single_aggs,
                                agg_exec.schema(),
                                1,
                            );
                            return Ok(Transformed::yes(Arc::new(collapsed)));
                        }
                    }
                    // Case B: `AggregateExec(Partial)` over `ScandalExec`.
                    if let Some(partial_agg) = downcast_plan::<AggregateExec>(&inner)
                        && *partial_agg.mode() == AggregateMode::Partial
                        && partial_agg.group_expr().is_true_no_grouping()
                        && partial_agg.filter_expr().iter().all(Option::is_none)
                        && partial_agg.fetch().is_none()
                        && matching_aggregates(partial_agg, agg_exec)
                        && let Some((scandal_exec, proj_exprs)) =
                            extract_scandal_with_proj_exprs(partial_agg.input(), Some(partial_agg))
                        && scandal_exec.output_partitions() <= 1
                        && let Some(lowered) = try_lower_aggs_full(
                            partial_agg.aggr_expr(),
                            AggOutput::Final,
                            &scandal_exec,
                            proj_exprs.as_deref(),
                        )?
                    {
                        let collapsed = ScandalAggExec::new(
                            scandal_exec,
                            AggregateMode::Single,
                            lowered,
                            agg_exec.schema(),
                            1,
                        );
                        return Ok(Transformed::yes(Arc::new(collapsed)));
                    }
                    Ok(Transformed::no(node))
                }
                AggregateMode::Single
                | AggregateMode::SinglePartitioned
                | AggregateMode::Partial => {
                    let is_partial = *agg_exec.mode() == AggregateMode::Partial;
                    let Some((scandal_exec, proj_exprs)) =
                        extract_scandal_with_proj_exprs(agg_exec.input(), Some(agg_exec))
                    else {
                        return Ok(Transformed::no(node));
                    };
                    let output = if agg_exec.aggr_expr().iter().any(|agg| agg.is_distinct()) {
                        if *agg_exec.mode() != AggregateMode::Single {
                            return Ok(Transformed::no(node));
                        }
                        AggOutput::Streamed
                    } else if is_partial {
                        AggOutput::Partial
                    } else {
                        AggOutput::Final
                    };
                    let lowered = try_lower_aggs_full(
                        agg_exec.aggr_expr(),
                        output,
                        &scandal_exec,
                        proj_exprs.as_deref(),
                    )?;
                    let (lowered, wrap_single_in_final) = match lowered {
                        Some(lowered) => (lowered, matches!(output, AggOutput::Streamed)),
                        None if *agg_exec.mode() == AggregateMode::Single
                            && matches!(output, AggOutput::Final) =>
                        {
                            // Single-partition Decimal AVG uses Partial states (count + sum)
                            // followed by a 1-row DataFusion Final merge for exact DecimalAverager
                            // precision/rounding parity.
                            let Some(partial_lowered) = try_lower_aggs_full(
                                agg_exec.aggr_expr(),
                                AggOutput::Partial,
                                &scandal_exec,
                                proj_exprs.as_deref(),
                            )?
                            else {
                                return Ok(Transformed::no(node));
                            };
                            (partial_lowered, true)
                        }
                        None => return Ok(Transformed::no(node)),
                    };
                    let out_parts = if is_partial {
                        agg_exec.properties().partitioning.partition_count().max(1)
                    } else {
                        1
                    };
                    // DataFusion may have combined Partial and Final for a single
                    // partition. Streamed DISTINCT sets and Decimal AVG states still
                    // need a final merge.
                    if wrap_single_in_final {
                        let mut states = Vec::with_capacity(lowered.len());
                        for agg in agg_exec.aggr_expr() {
                            states.extend(agg.state_fields()?);
                        }
                        let partial = ScandalAggExec::new(
                            scandal_exec,
                            AggregateMode::Partial,
                            lowered,
                            Arc::new(Schema::new_with_metadata(
                                states,
                                agg_exec.schema().metadata().clone(),
                            )),
                            1,
                        );
                        let final_agg = AggregateExec::try_new(
                            AggregateMode::Final,
                            PhysicalGroupBy::new_single(vec![]),
                            agg_exec.aggr_expr().to_vec(),
                            agg_exec.filter_expr().to_vec(),
                            Arc::new(partial),
                            agg_exec.input_schema(),
                        )?;
                        return Ok(Transformed::yes(Arc::new(final_agg)));
                    }
                    let rewritten = ScandalAggExec::new(
                        scandal_exec,
                        *agg_exec.mode(),
                        lowered,
                        agg_exec.schema(),
                        out_parts,
                    );
                    Ok(Transformed::yes(Arc::new(rewritten)))
                }
                _ => Ok(Transformed::no(node)),
            }
        })?;
        Ok(transformed.data)
    }

    fn name(&self) -> &'static str {
        "scandal_aggregate_pushdown"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

// Only a matching native Final may consume multiple rows per partial. Rebuild
// its input through known row-preserving operators, leaving limits, unknown
// consumers and standalone partials with their original state cardinality.
fn stream_into_final(
    input: &Arc<dyn ExecutionPlan>,
    merge: &AggregateExec,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    if input.fetch().is_some() {
        return Ok(None);
    }
    if downcast_plan::<CoalescePartitionsExec>(input).is_some()
        || downcast_plan::<BufferExec>(input).is_some()
        || downcast_plan::<CooperativeExec>(input).is_some()
    {
        let Some(child) = stream_into_final(input.children()[0], merge)? else {
            return Ok(None);
        };
        return Ok(Some(Arc::clone(input).replace_children(
            vec![child],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?));
    }
    let Some(partial) = downcast_plan::<AggregateExec>(input) else {
        return Ok(None);
    };
    if *partial.mode() != AggregateMode::Partial
        || !partial.group_expr().is_true_no_grouping()
        || partial.filter_expr().iter().any(Option::is_some)
        || !matching_aggregates(partial, merge)
    {
        return Ok(None);
    }
    let Some((scan, projection)) = extract_scandal_with_proj_exprs(partial.input(), Some(partial))
    else {
        return Ok(None);
    };
    let Some(lowered) = try_lower_aggs_full(
        partial.aggr_expr(),
        AggOutput::Streamed,
        &scan,
        projection.as_deref(),
    )?
    else {
        return Ok(None);
    };
    Ok(Some(Arc::new(ScandalAggExec::new(
        scan,
        AggregateMode::Partial,
        lowered,
        partial.schema(),
        partial.properties().partitioning.partition_count(),
    ))))
}

// Preserve fetched coalescers for ordinary aggregate pushdowns too.
fn preserve_fetched_partials(
    node: Arc<dyn ExecutionPlan>,
) -> DFResult<Transformed<Arc<dyn ExecutionPlan>>> {
    if node.fetch().is_some()
        && (node.is::<CoalescePartitionsExec>() || node.name() == "CoalesceBatchesExec")
    {
        return Ok(Transformed::new(node, false, TreeNodeRecursion::Jump));
    }
    Ok(Transformed::no(node))
}

// AggregateFunctionExpr equality omits distinctness and ordering. A UDAF
// sharing a SQL name with a built-in can also have different merge semantics.
fn matching_aggregates(partial: &AggregateExec, merge: &AggregateExec) -> bool {
    partial.aggr_expr() == merge.aggr_expr()
        && partial
            .aggr_expr()
            .iter()
            .zip(merge.aggr_expr())
            .all(|(state, consumer)| {
                state.is_distinct() == consumer.is_distinct()
                    && !consumer.ignore_nulls()
                    && consumer.order_bys().is_empty()
                    && state.fun().inner().as_ref().type_id()
                        == consumer.fun().inner().as_ref().type_id()
            })
}
