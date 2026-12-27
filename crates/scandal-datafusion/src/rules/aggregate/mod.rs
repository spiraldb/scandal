//! Format-agnostic aggregate, `DISTINCT`, and dictionary `GROUP BY` pushdown rule
//! ([`AggregatePushdownRule`]) over [`ScandalExec`].

mod grouped;
mod lowering;
#[cfg(test)]
mod tests;

use std::marker::PhantomData;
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
use datafusion::physical_plan::limit::LocalLimitExec;

use arrow_schema::{Schema, SchemaRef};
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_plan::PlanProperties;
use vortex_session::VortexSession;

use self::grouped::try_rewrite_grouped_aggregate;
use self::lowering::{AggOutput, extract_scandal_with_proj_exprs, try_lower_aggs_full};
use super::{downcast_plan, peel_coop};
use crate::exec::{AggregateEmit, ScanEmit, ScandalAggExpr, ScandalExec};

/// What the aggregate rule needs from an exact scan, in table coordinates.
pub trait AggregateSource: ExecutionPlan + Sized {
    fn emit(&self) -> &ScanEmit;
    fn table_schema(&self) -> &SchemaRef;
    fn table_slot_projection(&self) -> Option<&[usize]>;
    fn vortex_session(&self) -> &VortexSession;
    /// Only a source with an ordered scalar fallback may reduce decimal
    /// inputs without the row bound required for parallel merging.
    fn can_sum_decimal(&self, grouped: bool) -> bool;
    fn dynamic_filters(&self) -> &[PhysicalExprRef];
    /// True only if every producer retains its own check above the scan.
    fn dynamic_filters_are_hints(&self) -> bool {
        false
    }
    fn without_dynamic_filters(&self) -> Self;
    fn can_reduce(&self) -> bool;
    /// Prepare exact input rows before substituting keys and measures.
    fn aggregate_input(
        self: Arc<Self>,
        rows: Option<std::ops::Range<usize>>,
        filter: Option<&PhysicalExprRef>,
    ) -> Option<Arc<Self>> {
        (rows.is_none() && filter.is_none() && self.fetch().is_none() && self.can_reduce())
            .then_some(self)
    }
    /// The host can expose extra local keys as singleton DISTINCT states.
    fn distinct_keys(&self) -> bool {
        false
    }
    fn reduced(&self, output: ScanEmit, properties: PlanProperties) -> Self;

    fn output_partitions(&self) -> usize {
        self.properties().partitioning.partition_count()
    }

    fn with_aggregate(
        &self,
        mode: AggregateMode,
        aggs: Vec<ScandalAggExpr>,
        schema: SchemaRef,
        partitions: usize,
    ) -> Self {
        let output = AggregateEmit {
            mode,
            aggs: aggs.into(),
        };
        let properties = output.properties(schema, partitions);
        self.reduced(ScanEmit::Aggregate(Box::new(output)), properties)
    }
}

/// Rewrites ungrouped `AggregateExec` (`COUNT(*)`, `COUNT(expr)`, `MIN(expr)`, `MAX(expr)`,
/// `SUM(expr)`, `AVG(expr)`) over [`ScandalExec`] directly onto
/// `ScanEmit::Aggregate`, and `DISTINCT` / `GROUP BY` onto `ScanEmit::GroupBy`. Ungrouped
/// `COUNT(DISTINCT i64_column)` sends bounded partial states to DataFusion for the final union,
/// even on one partition.
#[derive(Debug, Clone)]
pub struct AggregatePushdownRule<T = ScandalExec>(PhantomData<T>);

impl<T> Default for AggregatePushdownRule<T> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl AggregatePushdownRule {
    /// Creates a new [`AggregatePushdownRule`].
    #[must_use]
    pub const fn new() -> Self {
        Self(PhantomData)
    }
}

impl<T: AggregateSource> PhysicalOptimizerRule for AggregatePushdownRule<T> {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let transformed =
            plan.transform_down_up(preserve_fetched_partials, |node| {
                let Some(agg_exec) = downcast_plan::<AggregateExec>(&node) else {
                    return Ok(Transformed::no(node));
                };
                if agg_exec.filter_expr().iter().any(Option::is_some) || agg_exec.fetch().is_some()
                {
                    return Ok(Transformed::no(node));
                }
                if !agg_exec.group_expr().is_true_no_grouping() {
                    return match try_rewrite_grouped_aggregate::<T>(agg_exec)? {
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
                                && let Some(input) =
                                    stream_into_final::<T>(agg_exec.input(), agg_exec)?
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
                        // Case A: `AggregateExec(Partial)` was already rewritten to `ScanEmit::Aggregate(Partial)`
                        // by the bottom-up walk — collapse the outer `Final -> CoalescePartitionsExec` only
                        // when single-partition; multi-partition plans keep `Final -> Coalesce -> ScandalExec(Partial)`.
                        if let Some(scandal_agg) = downcast_plan::<T>(&inner)
                            && let ScanEmit::Aggregate(agg_emit) = scandal_agg.emit()
                            && scandal_agg.output_partitions() <= 1
                            && !agg_emit.streams_partials()
                            && agg_emit.aggs().len() == agg_exec.aggr_expr().len()
                            && agg_emit
                                .aggs()
                                .iter()
                                .zip(agg_exec.aggr_expr())
                                .all(|(state, consumer)| state.matches_final(consumer))
                        {
                            let single_aggs: Vec<ScandalAggExpr> = agg_emit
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
                                let collapsed = scandal_agg.with_aggregate(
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
                                extract_scandal_with_proj_exprs::<T>(
                                    partial_agg.input(),
                                    Some(partial_agg),
                                )
                            && scandal_exec.output_partitions() <= 1
                            && let Some(lowered) = try_lower_aggs_full(
                                partial_agg.aggr_expr(),
                                AggOutput::Final,
                                scandal_exec.as_ref(),
                                proj_exprs.as_deref(),
                            )?
                        {
                            let collapsed = scandal_exec.with_aggregate(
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
                            extract_scandal_with_proj_exprs::<T>(agg_exec.input(), Some(agg_exec))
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
                            scandal_exec.as_ref(),
                            proj_exprs.as_deref(),
                        )?;
                        let (lowered, wrap_single_in_final) = match lowered {
                            Some(lowered) => (lowered, matches!(output, AggOutput::Streamed)),
                            None if matches!(output, AggOutput::Streamed)
                                && scandal_exec.distinct_keys() =>
                            {
                                return match try_rewrite_grouped_aggregate::<T>(agg_exec)? {
                                    Some(plan) => Ok(Transformed::yes(plan)),
                                    None => Ok(Transformed::no(node)),
                                };
                            }
                            None if *agg_exec.mode() == AggregateMode::Single
                                && matches!(output, AggOutput::Final) =>
                            {
                                // Single-partition Decimal AVG uses Partial states (count + sum)
                                // followed by a 1-row DataFusion Final merge for exact DecimalAverager
                                // precision/rounding parity.
                                let Some(partial_lowered) = try_lower_aggs_full(
                                    agg_exec.aggr_expr(),
                                    AggOutput::Partial,
                                    scandal_exec.as_ref(),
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
                            let partial = scandal_exec.with_aggregate(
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
                        let rewritten = scandal_exec.with_aggregate(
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
fn stream_into_final<T: AggregateSource>(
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
        let Some(child) = stream_into_final::<T>(input.children()[0], merge)? else {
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
    let Some((scan, projection)) =
        extract_scandal_with_proj_exprs::<T>(partial.input(), Some(partial))
    else {
        return Ok(None);
    };
    let Some(lowered) = try_lower_aggs_full(
        partial.aggr_expr(),
        AggOutput::Streamed,
        scan.as_ref(),
        projection.as_deref(),
    )?
    else {
        return if scan.distinct_keys() {
            try_rewrite_grouped_aggregate::<T>(partial)
        } else {
            Ok(None)
        };
    };
    Ok(Some(Arc::new(scan.with_aggregate(
        AggregateMode::Partial,
        lowered,
        partial.schema(),
        partial.properties().partitioning.partition_count(),
    ))))
}

// A fetch can truncate a stream of partial states, whose cardinality
// changes under pushdown. Above a final merge it only sees complete rows.
fn preserve_fetched_partials(
    node: Arc<dyn ExecutionPlan>,
) -> DFResult<Transformed<Arc<dyn ExecutionPlan>>> {
    if node.fetch().is_some()
        && (node.is::<CoalescePartitionsExec>() || node.name() == "CoalesceBatchesExec")
    {
        let mut input = peel_coop(node.children()[0]);
        if let Some(limit) = input.downcast_ref::<LocalLimitExec>() {
            input = peel_coop(limit.input());
        }
        if !input.downcast_ref::<AggregateExec>().is_some_and(|agg| {
            matches!(
                agg.mode(),
                AggregateMode::Final | AggregateMode::FinalPartitioned
            )
        }) {
            return Ok(Transformed::new(node, false, TreeNodeRecursion::Jump));
        }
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
