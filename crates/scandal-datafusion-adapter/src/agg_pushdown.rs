//! Format-agnostic aggregate, `DISTINCT`, and dictionary `GROUP BY` pushdown rule
//! ([`AggregatePushdownRule`]) over [`ScandalExec`].

use std::any::Any;
use std::sync::Arc;

use arrow_schema::{DataType, FieldRef, Schema};
use datafusion::common::Result as DFResult;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::functions_aggregate::average::Avg;
use datafusion::functions_aggregate::count::Count;
use datafusion::functions_aggregate::min_max::{Max, Min};
use datafusion::functions_aggregate::sum::Sum;
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column, Literal};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{Partitioning, PhysicalExprRef};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::buffer::BufferExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion_physical_expr_common::physical_expr::is_volatile;
use scandal::plan::FieldOrdinal;

use crate::agg_exec::{ScandalAggExec, ScandalAggExpr};
use crate::exec::{ScandalExec, ScandalProjectExec};
use crate::expr::convert_table_expr;
use crate::group_by_exec::ScandalGroupByExec;
use crate::optimizer::{downcast_plan, peel_coop, supports_minmax_or_count_col};

/// Rewrites ungrouped `AggregateExec` (`COUNT(*)`, `COUNT(expr)`, `MIN(expr)`, `MAX(expr)`,
/// `SUM(expr)`, `AVG(expr)`) over [`ScandalExec`] directly onto [`ScandalAggExec`], and single-key
/// `DISTINCT` / `GROUP BY` onto [`ScandalGroupByExec`]. Ungrouped `COUNT(DISTINCT i64_column)`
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
                    let Some(lowered) = try_lower_aggs_full(
                        agg_exec.aggr_expr(),
                        output,
                        &scandal_exec,
                        proj_exprs.as_deref(),
                    )?
                    else {
                        return Ok(Transformed::no(node));
                    };
                    let out_parts = if is_partial {
                        agg_exec.properties().partitioning.partition_count().max(1)
                    } else {
                        1
                    };
                    // DataFusion may have combined Partial and Final for a single
                    // partition. A stream of sets still needs a final union.
                    if matches!(output, AggOutput::Streamed) {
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

fn all_dynamic_filters_from_agg(scandal: &ScandalExec, agg: &AggregateExec) -> bool {
    let produced = agg.dynamic_expressions_produced();
    scandal.dynamic_filters().iter().all(|f| {
        produced.iter().any(|p| {
            Arc::ptr_eq(f, p)
                || (f.expression_id().is_some() && f.expression_id() == p.expression_id())
        })
    })
}

fn extract_scandal_with_proj_exprs(
    plan: &Arc<dyn ExecutionPlan>,
    owner_agg: Option<&AggregateExec>,
) -> Option<(Arc<ScandalExec>, Option<Vec<PhysicalExprRef>>)> {
    let mut cur = Arc::clone(plan);
    let mut composed_proj: Option<Vec<PhysicalExprRef>> = None;
    loop {
        cur = peel_coop(&cur);
        if cur.fetch().is_some() {
            return None;
        }
        if (cur.as_ref() as &dyn Any).is::<ScandalExec>() {
            let cloned: Arc<dyn Any + Send + Sync> = cur as Arc<dyn Any + Send + Sync>;
            let scandal = Arc::downcast::<ScandalExec>(cloned).ok()?;
            if scandal.has_deletes()
                || scandal.has_inexact_pushed_filter()
                || scandal.limit().is_some()
            {
                return None;
            }
            if !scandal.dynamic_filters().is_empty() {
                if let Some(agg) = owner_agg
                    && all_dynamic_filters_from_agg(&scandal, agg)
                {
                    return Some((Arc::new(scandal.without_dynamic_filters()), composed_proj));
                }
                return None;
            }
            return Some((scandal, composed_proj));
        }
        if let Some(proj) = downcast_plan::<ProjectionExec>(&cur).or_else(|| {
            downcast_plan::<ScandalProjectExec>(&cur).map(|exec| exec.projection().as_ref())
        }) {
            let mut step_exprs = Vec::with_capacity(proj.expr().len());
            for pe in proj.expr() {
                if is_volatile(&pe.expr) {
                    return None;
                }
                step_exprs.push(Arc::clone(&pe.expr));
            }
            composed_proj = Some(match composed_proj {
                None => step_exprs,
                Some(outer) => {
                    let mut next = Vec::with_capacity(outer.len());
                    for expr in outer {
                        next.push(substitute_proj_expr(&expr, &step_exprs)?);
                    }
                    next
                }
            });
            cur = Arc::clone(proj.input());
            continue;
        }
        if let Some(rep) = downcast_plan::<RepartitionExec>(&cur) {
            if matches!(rep.partitioning(), Partitioning::Hash(..)) {
                return None;
            }
            cur = Arc::clone(rep.input());
            continue;
        }
        if (downcast_plan::<CoalescePartitionsExec>(&cur).is_some()
            || cur.name() == "CoalesceBatchesExec")
            && cur.children().len() == 1
        {
            let next = Arc::clone(cur.children()[0]);
            cur = next;
            continue;
        }
        return None;
    }
}

fn substitute_proj_expr(
    expr: &PhysicalExprRef,
    mapping: &[PhysicalExprRef],
) -> Option<PhysicalExprRef> {
    let mut ok = true;
    let rewritten = Arc::clone(expr)
        .transform(|n| {
            if let Some(col) = (n.as_ref() as &dyn Any).downcast_ref::<Column>() {
                if let Some(repl) = mapping.get(col.index()) {
                    return Ok(Transformed::yes(Arc::clone(repl)));
                }
                ok = false;
            }
            Ok(Transformed::no(n))
        })
        .ok()?
        .data;
    ok.then_some(rewritten)
}

fn inline_expr_to_table_schema(
    expr: &PhysicalExprRef,
    proj_exprs: Option<&[PhysicalExprRef]>,
    scandal_exec: &ScandalExec,
) -> Option<PhysicalExprRef> {
    if is_volatile(expr) {
        return None;
    }
    let after_proj = match proj_exprs {
        Some(pe) => substitute_proj_expr(expr, pe)?,
        None => Arc::clone(expr),
    };
    let table_schema = scandal_exec.table_schema();
    let mut ok = true;
    let inlined = after_proj
        .transform(|n| {
            if let Some(col) = (n.as_ref() as &dyn Any).downcast_ref::<Column>() {
                let Some(&tbl_idx) = scandal_exec.projection().get(col.index()) else {
                    ok = false;
                    return Ok(Transformed::no(n));
                };
                let Some(field) = table_schema.fields().get(tbl_idx) else {
                    ok = false;
                    return Ok(Transformed::no(n));
                };
                let repl: PhysicalExprRef = Arc::new(Column::new(field.name(), tbl_idx));
                return Ok(Transformed::yes(repl));
            }
            Ok(Transformed::no(n))
        })
        .ok()?
        .data;
    (ok && !is_volatile(&inlined)).then_some(inlined)
}

fn collect_table_cols(expr: &PhysicalExprRef, table_schema: &Schema) -> Arc<[FieldOrdinal]> {
    let mut cols: Vec<FieldOrdinal> = collect_columns(expr)
        .into_iter()
        .filter_map(|c| {
            let idx = c.index();
            (idx < table_schema.fields().len()).then_some(FieldOrdinal(idx))
        })
        .collect();
    cols.sort_unstable();
    cols.dedup();
    Arc::from(cols)
}

fn direct_table_col(expr: &PhysicalExprRef, table_schema: &Schema) -> Option<FieldOrdinal> {
    let col = (expr.as_ref() as &dyn Any).downcast_ref::<Column>()?;
    (col.index() < table_schema.fields().len()).then_some(FieldOrdinal(col.index()))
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

impl ScandalAggExpr {
    /// A bottom-up rewrite has already replaced the native partial. Check
    /// the remaining consumer before removing it from the physical plan.
    fn matches_final(&self, consumer: &AggregateFunctionExpr) -> bool {
        if consumer.is_distinct() || consumer.ignore_nulls() || !consumer.order_bys().is_empty() {
            return false;
        }
        let function = consumer.fun().inner();
        let field = consumer.field();
        let dtype = field.data_type();
        match self {
            Self::CountStar | Self::CountCol { .. } | Self::CountExpr { .. } => {
                function.is::<Count>() && dtype == &DataType::Int64
            }
            Self::Min { data_type, .. } | Self::MinExpr { data_type, .. } => {
                function.is::<Min>() && dtype == data_type
            }
            Self::Max { data_type, .. } | Self::MaxExpr { data_type, .. } => {
                function.is::<Max>() && dtype == data_type
            }
            Self::Sum { data_type, .. } | Self::SumExpr { data_type, .. } => {
                function.is::<Sum>() && dtype == data_type
            }
            Self::AvgPartial { .. } => function.is::<Avg>() && dtype == &DataType::Float64,
            Self::CountDistinct { .. } | Self::AvgSingle { .. } => false,
        }
    }
}

fn try_rewrite_grouped_aggregate(agg: &AggregateExec) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    let wrap_in_final = match *agg.mode() {
        AggregateMode::Partial => {
            if matches!(agg.properties().partitioning, Partitioning::Hash(..)) {
                return Ok(None);
            }
            false
        }
        AggregateMode::Single => true,
        AggregateMode::SinglePartitioned
        | AggregateMode::Final
        | AggregateMode::FinalPartitioned
        | AggregateMode::PartialReduce => return Ok(None),
    };

    let gby = agg.group_expr();
    if gby.has_grouping_set()
        || gby.expr().len() != 1
        || !gby.null_expr().is_empty()
        || gby.groups().len() > 1
        || gby
            .groups()
            .first()
            .is_some_and(|flags| flags.iter().any(|&is_null| is_null))
    {
        return Ok(None);
    }

    let Some((scandal_exec, proj_exprs)) = extract_scandal_with_proj_exprs(agg.input(), None)
    else {
        return Ok(None);
    };
    let table_schema = scandal_exec.table_schema().as_ref();

    let (key_input_expr, key_name) = &gby.expr()[0];
    let Some(key_table_expr) =
        inline_expr_to_table_schema(key_input_expr, proj_exprs.as_deref(), &scandal_exec)
    else {
        return Ok(None);
    };
    let Some(key_field) = agg.schema().fields().first().cloned() else {
        return Ok(None);
    };
    if !is_supported_group_key_type(key_field.data_type())
        || key_table_expr.data_type(table_schema)? != *key_field.data_type()
    {
        return Ok(None);
    }
    let Some(key_vx_expr) =
        convert_table_expr(&key_table_expr, table_schema, scandal_exec.vortex_session())?
    else {
        return Ok(None);
    };
    let key_col = direct_table_col(&key_table_expr, table_schema);
    let key_ref_cols = collect_table_cols(&key_table_expr, table_schema);

    let Some(lowered_aggs) = try_lower_aggs_full(
        agg.aggr_expr(),
        AggOutput::Partial,
        &scandal_exec,
        proj_exprs.as_deref(),
    )?
    else {
        return Ok(None);
    };

    let partial_schema = if wrap_in_final {
        let mut fields: Vec<FieldRef> = Vec::with_capacity(1 + lowered_aggs.len() * 2);
        fields.push(key_field);
        for aggr_expr in agg.aggr_expr() {
            fields.extend(aggr_expr.state_fields()?);
        }
        Arc::new(Schema::new_with_metadata(
            fields,
            agg.schema().metadata().clone(),
        ))
    } else {
        agg.schema()
    };

    let expected_cols = 1 + lowered_aggs
        .iter()
        .map(|s| match s {
            ScandalAggExpr::AvgPartial { .. } => 2usize,
            _ => 1usize,
        })
        .sum::<usize>();
    if partial_schema.fields().len() != expected_cols {
        return Ok(None);
    }

    let out_partitions = if wrap_in_final {
        1
    } else {
        agg.properties().partitioning.partition_count().max(1)
    };

    let group_by_exec: Arc<dyn ExecutionPlan> = Arc::new(ScandalGroupByExec::new(
        scandal_exec,
        key_vx_expr,
        key_col,
        key_ref_cols,
        lowered_aggs,
        partial_schema,
        out_partitions,
    ));

    if wrap_in_final {
        let final_gby = PhysicalGroupBy::new_single(vec![(
            Arc::new(Column::new(key_name, 0)) as PhysicalExprRef,
            key_name.clone(),
        )]);
        let final_agg = AggregateExec::try_new(
            AggregateMode::Final,
            final_gby,
            agg.aggr_expr().to_vec(),
            vec![None; agg.aggr_expr().len()],
            group_by_exec,
            agg.input_schema(),
        )?;
        Ok(Some(Arc::new(final_agg)))
    } else {
        Ok(Some(group_by_exec))
    }
}

#[derive(Clone, Copy)]
enum AggOutput {
    Final,
    Partial,
    Streamed,
}

fn try_lower_aggs_full(
    aggs: &[Arc<AggregateFunctionExpr>],
    output: AggOutput,
    scandal_exec: &ScandalExec,
    proj_exprs: Option<&[PhysicalExprRef]>,
) -> DFResult<Option<Vec<ScandalAggExpr>>> {
    let table_schema = scandal_exec.table_schema().as_ref();
    let mut out = Vec::with_capacity(aggs.len());

    let is_partial = !matches!(output, AggOutput::Final);
    let streamed = matches!(output, AggOutput::Streamed);
    for agg in aggs {
        if !agg.order_bys().is_empty() || agg.ignore_nulls() {
            return Ok(None);
        }
        let function = agg.fun().inner();
        if agg.is_distinct() {
            // The list state is a contract with DataFusion's own Count accumulator.
            // A UDAF with the same SQL name need not have the same merge semantics.
            if !streamed || !function.is::<Count>() {
                return Ok(None);
            }
            let exprs = agg.expressions();
            let [expr] = exprs.as_slice() else {
                return Ok(None);
            };
            let Some(col) = inline_expr_to_table_schema(expr, proj_exprs, scandal_exec)
                .and_then(|expr| direct_table_col(&expr, table_schema))
            else {
                return Ok(None);
            };
            if table_schema.field(col.0).data_type() != &DataType::Int64
                || !matches!(agg.state_fields()?.as_slice(), [state]
                    if matches!(state.data_type(), DataType::List(item)
                        if item.data_type() == &DataType::Int64))
            {
                return Ok(None);
            }
            out.push(ScandalAggExpr::CountDistinct { col });
            continue;
        }
        let state_or_ret = if is_partial {
            agg.state_fields()?
        } else {
            vec![agg.field()]
        };
        let exprs = agg.expressions();

        if function.is::<Count>() {
            if state_or_ret.len() != 1 || state_or_ret[0].data_type() != &DataType::Int64 {
                return Ok(None);
            }
            if exprs.is_empty() {
                out.push(ScandalAggExpr::CountStar);
                continue;
            }
            if exprs.len() != 1 {
                return Ok(None);
            }
            if let Some(lit) = (exprs[0].as_ref() as &dyn Any).downcast_ref::<Literal>() {
                if lit.value().is_null() {
                    return Ok(None);
                }
                out.push(ScandalAggExpr::CountStar);
                continue;
            }
            let Some(table_expr) = inline_expr_to_table_schema(&exprs[0], proj_exprs, scandal_exec)
            else {
                return Ok(None);
            };
            if let Some(col) = direct_table_col(&table_expr, table_schema) {
                let col_dt = table_schema.field(col.0).data_type();
                if !supports_minmax_or_count_col(col_dt) || (streamed && !col_dt.is_integer()) {
                    return Ok(None);
                }
                out.push(ScandalAggExpr::CountCol { col });
                continue;
            }
            let Some(vx_expr) =
                convert_table_expr(&table_expr, table_schema, scandal_exec.vortex_session())?
            else {
                return Ok(None);
            };
            out.push(ScandalAggExpr::CountExpr {
                expr: vx_expr,
                cols: collect_table_cols(&table_expr, table_schema),
            });
        } else if function.is::<Min>() || function.is::<Max>() {
            if exprs.len() != 1 || state_or_ret.len() != 1 {
                return Ok(None);
            }
            let ret_dt = state_or_ret[0].data_type().clone();
            if !supports_minmax_or_count_col(&ret_dt) {
                return Ok(None);
            }
            let Some(table_expr) = inline_expr_to_table_schema(&exprs[0], proj_exprs, scandal_exec)
            else {
                return Ok(None);
            };
            if table_expr.data_type(table_schema)? != ret_dt {
                return Ok(None);
            }
            let is_min = function.is::<Min>();
            if let Some(col) = direct_table_col(&table_expr, table_schema) {
                out.push(if is_min {
                    ScandalAggExpr::Min {
                        col,
                        data_type: ret_dt,
                    }
                } else {
                    ScandalAggExpr::Max {
                        col,
                        data_type: ret_dt,
                    }
                });
                continue;
            }
            let Some(vx_expr) =
                convert_table_expr(&table_expr, table_schema, scandal_exec.vortex_session())?
            else {
                return Ok(None);
            };
            let cols = collect_table_cols(&table_expr, table_schema);
            out.push(if is_min {
                ScandalAggExpr::MinExpr {
                    expr: vx_expr,
                    cols,
                    data_type: ret_dt,
                }
            } else {
                ScandalAggExpr::MaxExpr {
                    expr: vx_expr,
                    cols,
                    data_type: ret_dt,
                }
            });
        } else if function.is::<Sum>() {
            if exprs.len() != 1 || state_or_ret.len() != 1 {
                return Ok(None);
            }
            let ret_dt = state_or_ret[0].data_type().clone();
            let Some(raw_table_expr) =
                inline_expr_to_table_schema(&exprs[0], proj_exprs, scandal_exec)
            else {
                return Ok(None);
            };
            let table_expr = unwrap_sum_widening_cast(raw_table_expr, &ret_dt, table_schema)?;
            let in_dt = table_expr.data_type(table_schema)?;
            if !is_supported_sum_types(&in_dt, &ret_dt) {
                return Ok(None);
            }
            if let Some(col) = direct_table_col(&table_expr, table_schema) {
                out.push(ScandalAggExpr::Sum {
                    col,
                    data_type: ret_dt,
                });
                continue;
            }
            let Some(vx_expr) =
                convert_table_expr(&table_expr, table_schema, scandal_exec.vortex_session())?
            else {
                return Ok(None);
            };
            out.push(ScandalAggExpr::SumExpr {
                expr: vx_expr,
                cols: collect_table_cols(&table_expr, table_schema),
                data_type: ret_dt,
            });
        } else if function.is::<Avg>() {
            if exprs.len() != 1 {
                return Ok(None);
            }
            let Some(table_expr) = inline_expr_to_table_schema(&exprs[0], proj_exprs, scandal_exec)
            else {
                return Ok(None);
            };
            let in_dt = table_expr.data_type(table_schema)?;
            if !is_supported_avg_input(&in_dt) {
                return Ok(None);
            }
            let non_null = !table_expr.nullable(table_schema)?;
            let Some(vx_expr) =
                convert_table_expr(&table_expr, table_schema, scandal_exec.vortex_session())?
            else {
                return Ok(None);
            };
            let cols = collect_table_cols(&table_expr, table_schema);
            if is_partial {
                if state_or_ret.len() != 2
                    || state_or_ret[0].data_type() != &DataType::UInt64
                    || state_or_ret[1].data_type() != &DataType::Float64
                {
                    return Ok(None);
                }
                out.push(ScandalAggExpr::AvgPartial {
                    expr: vx_expr,
                    cols,
                    non_null,
                });
            } else {
                if state_or_ret.len() != 1 || state_or_ret[0].data_type() != &DataType::Float64 {
                    return Ok(None);
                }
                out.push(ScandalAggExpr::AvgSingle {
                    expr: vx_expr,
                    cols,
                    non_null,
                });
            }
        } else {
            return Ok(None);
        }
    }
    // Every input is bound to the same declared table. The final merge
    // needs a compatible state for every companion in the batch.
    if streamed && !out.iter().all(ScandalAggExpr::supports_streaming_partial) {
        return Ok(None);
    }
    Ok(Some(out))
}

const fn is_supported_group_key_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Utf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::BinaryView
    )
}

const fn is_supported_sum_types(in_type: &DataType, out_type: &DataType) -> bool {
    matches!(
        (in_type, out_type),
        (
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
            DataType::Int64,
        ) | (
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
            DataType::UInt64,
        ) | (DataType::Float32 | DataType::Float64, DataType::Float64)
    )
}

const fn is_supported_avg_input(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
    )
}

fn unwrap_sum_widening_cast(
    expr: PhysicalExprRef,
    out_type: &DataType,
    schema: &Schema,
) -> DFResult<PhysicalExprRef> {
    if let Some(cast) = (expr.as_ref() as &dyn Any).downcast_ref::<CastExpr>() {
        let inner = cast.expr();
        let inner_dt = inner.data_type(schema)?;
        let matches_sum_widening = matches!(
            (&inner_dt, cast.cast_type(), out_type),
            (
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
                DataType::Int64,
                DataType::Int64,
            ) | (
                DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
                DataType::UInt64,
                DataType::UInt64,
            )
        );
        if matches_sum_widening {
            return Ok(Arc::clone(inner));
        }
    }
    Ok(expr)
}

#[cfg(test)]
mod tests;
