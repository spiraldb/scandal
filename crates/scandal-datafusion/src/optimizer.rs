//! Custom DataFusion 56 [`PhysicalOptimizerRule`]s for `scandal-datafusion`:
//! 1. [`AggregatePushdownRule`]: Rewrites ungrouped `COUNT(*)`, `COUNT(col)`, `MIN(col)`, `MAX(col)`,
//!    and `SUM(col)` (`AggregateExec` over [`ScandalExec`]) onto [`ScandalAggExec`] (`ScanAggState`).
//! 2. [`TopKZoneOrderRule`]: Reorders zones/RowGroups in [`ScandalExec`] beneath `SortExec(fetch=K)`
//!    in best-first order (`min` ASC / `max` DESC) so DataFusion's TopK `DynamicFilter` tightens on
//!    the first morsel and prunes remaining zones in 0 leaf I/O.
//! 3. `SortedProbeJoinRule` (`#[cfg(feature = "probe")]`): Rewrites `HashJoinExec(LeftSemi | LeftAnti | RightSemi | RightAnti)`
//!    against a declared-sorted [`ScandalExec`] (`ScandalTableConfig::with_sort_order`) onto
//!    `ScandalSortedProbeExec` (`scandal::probe::sorted::SortedProbe`).

use std::any::Any;
use std::sync::Arc;

use arrow_schema::DataType;
use datafusion::common::Result as DFResult;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::execution::SessionStateBuilder;
#[cfg(feature = "probe")]
use datafusion::logical_expr::JoinType;
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::expressions::{Column, Literal};
#[cfg(feature = "probe")]
use datafusion::physical_expr::{LexOrdering, Partitioning, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
#[cfg(feature = "probe")]
use datafusion::physical_plan::filter::FilterExec;
#[cfg(feature = "probe")]
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use scandal::plan::FieldId;
#[cfg(feature = "probe")]
use scandal::probe::sorted::MatchMode;

use crate::agg_exec::{ScandalAggExec, ScandalAggExpr};
use crate::exec::ScandalExec;
#[cfg(feature = "probe")]
use crate::expr::is_pure_dynamic_filter;
#[cfg(feature = "probe")]
use crate::probe_exec::ScandalSortedProbeExec;
#[cfg(feature = "probe")]
use crate::provider::ScandalFormat;

/// Registers all `scandal-datafusion` [`PhysicalOptimizerRule`]s onto a DataFusion [`SessionStateBuilder`].
///
/// Inserts [`AggregatePushdownRule`], `SortedProbeJoinRule`, and [`TopKZoneOrderRule`] immediately
/// before `PushdownSort` and `FilterPushdown(post_optimization)` so:
/// - `ProjectionPushdown` and `JoinSelection` have already narrowed projections and join modes,
/// - `SortExec` above semi/anti-joins has not been pushed into `HashJoinExec`'s child, and
/// - `FilterPushdown(post_optimization)` attaches `SortExec`'s TopK `DynamicFilterPhysicalExpr`
///   onto the zone-ordered [`ScandalExec`].
#[must_use]
pub fn register_scandal_rules(mut builder: SessionStateBuilder) -> SessionStateBuilder {
    let mut base = builder.physical_optimizers().take().unwrap_or_default();
    let insert_pos = base
        .rules
        .iter()
        .position(|r| r.name() == "PushdownSort")
        .or_else(|| {
            base.rules
                .iter()
                .rposition(|r| r.name().eq_ignore_ascii_case("filter_pushdown"))
        })
        .unwrap_or(base.rules.len());

    #[cfg_attr(not(feature = "probe"), allow(unused_mut))]
    let mut custom: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> = vec![
        Arc::new(AggregatePushdownRule::new()),
        Arc::new(TopKZoneOrderRule::new()),
    ];
    #[cfg(feature = "probe")]
    custom.push(Arc::new(SortedProbeJoinRule::new()));

    base.rules.splice(insert_pos..insert_pos, custom);
    builder.with_physical_optimizer_rules(base.rules)
}

/// Rewrites ungrouped `AggregateExec` (`COUNT(*)`, `COUNT(col)`, `MIN(col)`, `MAX(col)`, `SUM(col)`)
/// over [`ScandalExec`] directly onto [`ScandalAggExec`].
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
        let transformed = plan.transform_up(|node| {
            let Some(agg_exec) = downcast_plan::<AggregateExec>(&node) else {
                return Ok(Transformed::no(node));
            };
            if !agg_exec.group_expr().is_empty()
                || agg_exec.aggr_expr().is_empty()
                || agg_exec.filter_expr().iter().any(Option::is_some)
            {
                return Ok(Transformed::no(node));
            }

            match *agg_exec.mode() {
                // Multi-partition canonical shape:
                // `AggregateExec(Final) -> CoalescePartitionsExec -> AggregateExec(Partial) | ScandalAggExec(Partial)`
                AggregateMode::Final => {
                    let mid = peel_coop(agg_exec.input());
                    if downcast_plan::<CoalescePartitionsExec>(&mid).is_none() {
                        return Ok(Transformed::no(node));
                    }
                    let mid_children = mid.children();
                    let Some(child0) = mid_children.first().copied() else {
                        return Ok(Transformed::no(node));
                    };
                    let inner = peel_coop(child0);
                    // Case A: `AggregateExec(Partial)` was already rewritten to `ScandalAggExec(Partial)`
                    // by the bottom-up walk — collapse the outer `Final -> CoalescePartitionsExec`!
                    if let Some(scandal_agg) = downcast_plan::<ScandalAggExec>(&inner)
                        && scandal_agg.schema() == agg_exec.schema()
                    {
                        let collapsed = ScandalAggExec::new(
                            Arc::clone(scandal_agg.source()),
                            AggregateMode::Single,
                            scandal_agg.aggs().to_vec(),
                            agg_exec.schema(),
                            1,
                        );
                        return Ok(Transformed::yes(Arc::new(collapsed)));
                    }
                    // Case B: `AggregateExec(Partial)` over `ScandalExec`.
                    if let Some(partial_agg) = downcast_plan::<AggregateExec>(&inner)
                        && *partial_agg.mode() == AggregateMode::Partial
                        && partial_agg.group_expr().is_empty()
                        && partial_agg.filter_expr().iter().all(Option::is_none)
                        && physical_exprs_equal_aggs(agg_exec.aggr_expr(), partial_agg.aggr_expr())
                        && let Some((scandal_exec, proj_map)) =
                            extract_direct_scandal(partial_agg.input())
                        && let Some(lowered) = try_lower_aggs(
                            partial_agg.aggr_expr(),
                            &scandal_exec,
                            proj_map.as_deref(),
                        )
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
                AggregateMode::Single | AggregateMode::Partial => {
                    let Some((scandal_exec, proj_map)) = extract_direct_scandal(agg_exec.input())
                    else {
                        return Ok(Transformed::no(node));
                    };
                    let Some(lowered) =
                        try_lower_aggs(agg_exec.aggr_expr(), &scandal_exec, proj_map.as_deref())
                    else {
                        return Ok(Transformed::no(node));
                    };
                    let out_parts = agg_exec.properties().partitioning.partition_count().max(1);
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

/// Reorders zones/RowGroups in [`ScandalExec`] beneath `SortExec(fetch=K)` in best-first order
/// (`min` ASC / `max` DESC) so DataFusion's TopK `DynamicFilter` prunes 80%+ of zones in 0 leaf I/O.
#[derive(Debug, Default, Clone)]
pub struct TopKZoneOrderRule;

impl TopKZoneOrderRule {
    /// Creates a new [`TopKZoneOrderRule`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl PhysicalOptimizerRule for TopKZoneOrderRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let transformed = plan.transform_up(|node| {
            // Canonical multi-partition TopK shape:
            // `SortPreservingMergeExec(fetch=K) -> SortExec(fetch=K, preserve_partitioning=true) -> ... -> ScandalExec`
            // Collapse into a single-partition `SortExec(fetch=K, preserve_partitioning=false)` over
            // `ScandalExec(partitions=1, zone_sort_order=...)` so `topk_emitter_count == 1` tightens
            // `DynamicFilterPhysicalExpr` on the very first zone batch!
            if let Some(spm) = downcast_plan::<SortPreservingMergeExec>(&node) {
                let mid = peel_coop(spm.input());
                if let Some(sort_exec) = downcast_plan::<SortExec>(&mid)
                    && let Some(sort_fetch) = sort_exec.fetch()
                {
                    let eff_fetch = spm.fetch().map_or(sort_fetch, |f| f.min(sort_fetch));
                    if eff_fetch > 0 && eff_fetch <= 65_536 {
                        let primary_sort = sort_exec.expr().first();
                        if let Some(col) =
                            (primary_sort.expr.as_ref() as &dyn Any).downcast_ref::<Column>()
                            && let Some(single_p_input) = try_attach_zone_sort_single_partition(
                                Arc::clone(sort_exec.input()),
                                col.index(),
                                primary_sort.options,
                            )?
                        {
                            let collapsed_sort =
                                SortExec::new(sort_exec.expr().clone(), single_p_input)
                                    .with_fetch(Some(eff_fetch))
                                    .with_preserve_partitioning(false);
                            return Ok(Transformed::yes(Arc::new(collapsed_sort)));
                        }
                    }
                }
            }

            let Some(sort_exec) = downcast_plan::<SortExec>(&node) else {
                return Ok(Transformed::no(node));
            };
            let Some(fetch) = sort_exec.fetch() else {
                return Ok(Transformed::no(node));
            };
            if fetch == 0 || fetch > 65_536 || sort_exec.preserve_partitioning() {
                return Ok(Transformed::no(node));
            }
            let primary_sort = sort_exec.expr().first();
            let Some(col) = (primary_sort.expr.as_ref() as &dyn Any).downcast_ref::<Column>()
            else {
                return Ok(Transformed::no(node));
            };

            let Some(rewritten_input) = try_attach_zone_sort_single_partition(
                Arc::clone(sort_exec.input()),
                col.index(),
                primary_sort.options,
            )?
            else {
                return Ok(Transformed::no(node));
            };
            let updated_sort = node.replace_children(
                vec![rewritten_input],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?;
            Ok(Transformed::yes(updated_sort))
        })?;
        Ok(transformed.data)
    }

    fn name(&self) -> &'static str {
        "scandal_topk_zone_order"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Rewrites `HashJoinExec(LeftSemi | LeftAnti | RightSemi | RightAnti)` against a declared-sorted
/// [`ScandalExec`] (`ScandalTableConfig::with_sort_order`) onto [`ScandalSortedProbeExec`].
#[cfg(feature = "probe")]
#[derive(Debug, Default, Clone)]
pub struct SortedProbeJoinRule;

#[cfg(feature = "probe")]
impl SortedProbeJoinRule {
    /// Creates a new [`SortedProbeJoinRule`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

#[cfg(feature = "probe")]
impl PhysicalOptimizerRule for SortedProbeJoinRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let transformed = plan.transform_up(|node| {
            let Some(hj) = downcast_plan::<HashJoinExec>(&node) else {
                return Ok(Transformed::no(node));
            };
            if hj.filter().is_some() || hj.on().len() != 1 {
                return Ok(Transformed::no(node));
            }
            let (left_on, right_on) = &hj.on()[0];

            let (match_mode, probe_side_plan, probe_on_expr, key_side_plan, key_on_expr) =
                match *hj.join_type() {
                    JoinType::LeftSemi => {
                        (MatchMode::Include, hj.left(), left_on, hj.right(), right_on)
                    }
                    JoinType::LeftAnti => {
                        (MatchMode::Exclude, hj.left(), left_on, hj.right(), right_on)
                    }
                    JoinType::RightSemi => {
                        (MatchMode::Include, hj.right(), right_on, hj.left(), left_on)
                    }
                    JoinType::RightAnti => {
                        (MatchMode::Exclude, hj.right(), right_on, hj.left(), left_on)
                    }
                    _ => return Ok(Transformed::no(node)),
                };

            let Some(probe_col_expr) =
                (probe_on_expr.as_ref() as &dyn Any).downcast_ref::<Column>()
            else {
                return Ok(Transformed::no(node));
            };
            let Some((scandal_exec, pushed_sort_opt)) =
                peel_to_scandal_exec_with_sort(probe_side_plan)
            else {
                return Ok(Transformed::no(node));
            };

            if !matches!(
                scandal_exec.format(),
                ScandalFormat::Vortex | ScandalFormat::Parquet
            ) || scandal_exec.storage().has_deletes()
                || scandal_exec.is_lazy_files()
                || !scandal_exec.pushed_predicates().is_empty()
                || scandal_exec.limit().is_some()
            {
                return Ok(Transformed::no(node));
            }

            let Some(&table_key_idx) = scandal_exec.projection().get(probe_col_expr.index()) else {
                return Ok(Transformed::no(node));
            };
            let Some(key_field) = scandal_exec.table_schema().fields().get(table_key_idx) else {
                return Ok(Transformed::no(node));
            };
            if !ScandalSortedProbeExec::supports_key_type(key_field.data_type())
                || (hj.null_aware && key_field.is_nullable())
            {
                return Ok(Transformed::no(node));
            };

            // Verify declared physical sort order starts with `key_field.name()`.
            let Some((declared_col, sort_order_ref)) = scandal_exec.config().sort_order.first()
            else {
                return Ok(Transformed::no(node));
            };
            if declared_col != key_field.name() {
                return Ok(Transformed::no(node));
            }
            let sort_order = *sort_order_ref;

            let final_table_proj: Vec<usize> = match &hj.projection {
                Some(proj_indices) => {
                    let mut out = Vec::with_capacity(proj_indices.len());
                    for &slot in proj_indices.iter() {
                        let Some(&tbl_idx) = scandal_exec.projection().get(slot) else {
                            return Ok(Transformed::no(node));
                        };
                        out.push(tbl_idx);
                    }
                    out
                }
                None => scandal_exec.projection().to_vec(),
            };

            let remapped_sort = match pushed_sort_opt {
                None => None,
                Some((orig_lex, orig_fetch)) => {
                    let Some(remapped) = remap_lex_ordering_through_proj(
                        &orig_lex,
                        hj.projection.as_deref(),
                        hj.schema().as_ref(),
                    ) else {
                        return Ok(Transformed::no(node));
                    };
                    Some((remapped, orig_fetch))
                }
            };

            let orig_partitioning = hj.properties().partitioning.clone();
            let out_parts = orig_partitioning.partition_count().max(1);
            let mut result_plan = Arc::new(ScandalSortedProbeExec::try_new(
                Arc::clone(key_side_plan),
                Arc::clone(key_on_expr),
                scandal_exec,
                FieldId(table_key_idx),
                sort_order,
                match_mode,
                hj.null_aware,
                final_table_proj,
                hj.schema(),
                if matches!(orig_partitioning, Partitioning::Hash(..)) {
                    1
                } else {
                    out_parts
                },
            )?) as Arc<dyn ExecutionPlan>;

            if let Partitioning::Hash(exprs, p) = orig_partitioning {
                result_plan = Arc::new(RepartitionExec::try_new(
                    result_plan,
                    Partitioning::Hash(exprs, p),
                )?);
            }
            if let Some((lex, fetch_opt)) = remapped_sort {
                let preserve = result_plan.properties().partitioning.partition_count() > 1;
                result_plan = Arc::new(
                    SortExec::new(lex, result_plan)
                        .with_fetch(fetch_opt)
                        .with_preserve_partitioning(preserve),
                );
            }
            Ok(Transformed::yes(result_plan))
        })?;
        Ok(transformed.data)
    }

    fn name(&self) -> &'static str {
        "scandal_sorted_probe_join"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn downcast_plan<T: 'static>(plan: &Arc<dyn ExecutionPlan>) -> Option<&T> {
    (plan.as_ref() as &dyn Any).downcast_ref::<T>()
}

fn peel_coop(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let mut cur = Arc::clone(plan);
    while (cur.name() == "CooperativeExec" || cur.name() == "BufferExec")
        && cur.children().len() == 1
    {
        let next = Arc::clone(cur.children()[0]);
        cur = next;
    }
    cur
}

fn extract_direct_scandal(
    plan: &Arc<dyn ExecutionPlan>,
) -> Option<(Arc<ScandalExec>, Option<Vec<usize>>)> {
    let mut cur = Arc::clone(plan);
    let mut composed_proj: Option<Vec<usize>> = None;
    loop {
        cur = peel_coop(&cur);
        if (cur.as_ref() as &dyn Any).is::<ScandalExec>() {
            let cloned: Arc<dyn Any + Send + Sync> = cur as Arc<dyn Any + Send + Sync>;
            let scandal = Arc::downcast::<ScandalExec>(cloned).ok()?;
            if scandal.storage().has_deletes()
                || scandal.has_inexact_pushed_filter()
                || !scandal.dynamic_filters().is_empty()
                || scandal.limit().is_some()
            {
                return None;
            }
            return Some((scandal, composed_proj));
        }
        if let Some(proj) = downcast_plan::<ProjectionExec>(&cur) {
            let mut step_indices = Vec::with_capacity(proj.expr().len());
            for pe in proj.expr() {
                let col = (pe.expr.as_ref() as &dyn Any).downcast_ref::<Column>()?;
                step_indices.push(col.index());
            }
            composed_proj = Some(match composed_proj {
                None => step_indices,
                Some(outer) => {
                    let mut next = Vec::with_capacity(outer.len());
                    for slot in outer {
                        next.push(*step_indices.get(slot)?);
                    }
                    next
                }
            });
            cur = Arc::clone(proj.input());
            continue;
        }
        if (downcast_plan::<RepartitionExec>(&cur).is_some()
            || downcast_plan::<CoalescePartitionsExec>(&cur).is_some()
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

#[cfg(feature = "probe")]
type PushedSortSpec = Option<(LexOrdering, Option<usize>)>;

#[cfg(feature = "probe")]
fn peel_to_scandal_exec_with_sort(
    plan: &Arc<dyn ExecutionPlan>,
) -> Option<(Arc<ScandalExec>, PushedSortSpec)> {
    let mut cur = Arc::clone(plan);
    let mut pushed_sort: Option<(LexOrdering, Option<usize>)> = None;
    loop {
        cur = peel_coop(&cur);
        if (cur.as_ref() as &dyn Any).is::<ScandalExec>() {
            let cloned: Arc<dyn Any + Send + Sync> = cur as Arc<dyn Any + Send + Sync>;
            let mut scandal = (*Arc::downcast::<ScandalExec>(cloned).ok()?).clone_clean_for_probe();
            let _ = &mut scandal;
            return Some((Arc::new(scandal), pushed_sort));
        }
        if let Some(sort_exec) = downcast_plan::<SortExec>(&cur) {
            if pushed_sort.is_some() {
                return None;
            }
            pushed_sort = Some((sort_exec.expr().clone(), sort_exec.fetch()));
            cur = Arc::clone(sort_exec.input());
            continue;
        }
        if let Some(filter_exec) = downcast_plan::<FilterExec>(&cur)
            && is_pure_dynamic_filter(filter_exec.predicate())
            && filter_exec.projection().is_none()
        {
            cur = Arc::clone(filter_exec.input());
            continue;
        }
        if (downcast_plan::<RepartitionExec>(&cur).is_some()
            || downcast_plan::<CoalescePartitionsExec>(&cur).is_some()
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

#[cfg(feature = "probe")]
fn remap_lex_ordering_through_proj(
    lex: &LexOrdering,
    proj: Option<&[usize]>,
    out_schema: &arrow_schema::Schema,
) -> Option<LexOrdering> {
    let Some(proj_indices) = proj else {
        return Some(lex.clone());
    };
    let mut exprs = Vec::with_capacity(lex.len());
    for sort_expr in lex.iter() {
        let col = (sort_expr.expr.as_ref() as &dyn Any).downcast_ref::<Column>()?;
        let new_slot = proj_indices.iter().position(|&idx| idx == col.index())?;
        let field = out_schema.fields().get(new_slot)?;
        exprs.push(PhysicalSortExpr {
            expr: Arc::new(Column::new(field.name(), new_slot)) as Arc<dyn PhysicalExpr>,
            options: sort_expr.options,
        });
    }
    LexOrdering::new(exprs)
}

fn physical_exprs_equal_aggs(
    final_aggs: &[Arc<AggregateFunctionExpr>],
    partial_aggs: &[Arc<AggregateFunctionExpr>],
) -> bool {
    if final_aggs.len() != partial_aggs.len() {
        return false;
    }
    final_aggs.iter().zip(partial_aggs).all(|(a, b)| {
        a.fun().name() == b.fun().name() && a.field().data_type() == b.field().data_type()
    })
}

fn resolve_agg_table_col(
    col: &Column,
    scandal_exec: &ScandalExec,
    proj_map: Option<&[usize]>,
) -> Option<usize> {
    let scan_proj_slot = match proj_map {
        Some(map) => *map.get(col.index())?,
        None => col.index(),
    };
    scandal_exec.projection().get(scan_proj_slot).copied()
}

fn try_lower_aggs(
    aggs: &[Arc<AggregateFunctionExpr>],
    scandal_exec: &ScandalExec,
    proj_map: Option<&[usize]>,
) -> Option<Vec<ScandalAggExpr>> {
    let mut out = Vec::with_capacity(aggs.len());
    for agg in aggs {
        if agg.is_distinct() || !agg.order_bys().is_empty() || agg.state_fields().ok()?.len() != 1 {
            return None;
        }
        let fn_name = agg.fun().name();
        let ret_dt = agg.field().data_type().clone();
        let exprs = agg.expressions();

        if fn_name.eq_ignore_ascii_case("count") {
            if ret_dt != DataType::Int64 {
                return None;
            }
            if exprs.is_empty() {
                out.push(ScandalAggExpr::CountStar);
                continue;
            }
            if exprs.len() != 1 {
                return None;
            }
            if let Some(lit) = (exprs[0].as_ref() as &dyn Any).downcast_ref::<Literal>() {
                if lit.value().is_null() {
                    return None;
                }
                out.push(ScandalAggExpr::CountStar);
                continue;
            }
            let col = (exprs[0].as_ref() as &dyn Any).downcast_ref::<Column>()?;
            let tbl_idx = resolve_agg_table_col(col, scandal_exec, proj_map)?;
            let col_dt = scandal_exec
                .table_schema()
                .fields()
                .get(tbl_idx)?
                .data_type();
            if !supports_minmax_or_count_col(col_dt) {
                return None;
            }
            out.push(ScandalAggExpr::CountCol {
                col: FieldId(tbl_idx),
            });
        } else if fn_name.eq_ignore_ascii_case("min") || fn_name.eq_ignore_ascii_case("max") {
            if exprs.len() != 1 || !supports_minmax_or_count_col(&ret_dt) {
                return None;
            }
            let col = (exprs[0].as_ref() as &dyn Any).downcast_ref::<Column>()?;
            let tbl_idx = resolve_agg_table_col(col, scandal_exec, proj_map)?;
            if fn_name.eq_ignore_ascii_case("min") {
                out.push(ScandalAggExpr::Min {
                    col: FieldId(tbl_idx),
                    data_type: ret_dt,
                });
            } else {
                out.push(ScandalAggExpr::Max {
                    col: FieldId(tbl_idx),
                    data_type: ret_dt,
                });
            }
        } else if fn_name.eq_ignore_ascii_case("sum") {
            if exprs.len() != 1
                || !matches!(
                    ret_dt,
                    DataType::Int64 | DataType::UInt64 | DataType::Float64
                )
            {
                return None;
            }
            let col = (exprs[0].as_ref() as &dyn Any).downcast_ref::<Column>()?;
            let tbl_idx = resolve_agg_table_col(col, scandal_exec, proj_map)?;
            let src_dt = scandal_exec
                .table_schema()
                .fields()
                .get(tbl_idx)?
                .data_type();
            if !matches!(
                src_dt,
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
            ) {
                return None;
            }
            out.push(ScandalAggExpr::Sum {
                col: FieldId(tbl_idx),
                data_type: ret_dt,
            });
        } else {
            return None;
        }
    }
    Some(out)
}

fn supports_minmax_or_count_col(dt: &DataType) -> bool {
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
            | DataType::Date32
            | DataType::Date64
            | DataType::Utf8
            | DataType::Utf8View
    )
}

fn try_attach_zone_sort_single_partition(
    plan: Arc<dyn ExecutionPlan>,
    projected_col_idx: usize,
    options: arrow_schema::SortOptions,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    let cur = peel_coop(&plan);
    if let Some(scandal) = downcast_plan::<ScandalExec>(&cur) {
        if scandal.zone_sort_order().is_some() || scandal.storage().has_deletes() {
            return Ok(None);
        }
        let Some(&table_col_idx) = scandal.projection().get(projected_col_idx) else {
            return Ok(None);
        };
        let Some(field) = scandal.table_schema().fields().get(table_col_idx) else {
            return Ok(None);
        };
        if !supports_minmax_or_count_col(field.data_type()) {
            return Ok(None);
        }
        let updated =
            scandal.clone_with_zone_sort_and_partitions(FieldId(table_col_idx), options, 1);
        return Ok(Some(Arc::new(updated)));
    }

    if let Some(proj) = downcast_plan::<ProjectionExec>(&cur) {
        let Some(proj_expr) = proj.expr().get(projected_col_idx) else {
            return Ok(None);
        };
        let Some(inner_col) = (proj_expr.expr.as_ref() as &dyn Any).downcast_ref::<Column>() else {
            return Ok(None);
        };
        let Some(new_child) = try_attach_zone_sort_single_partition(
            Arc::clone(proj.input()),
            inner_col.index(),
            options,
        )?
        else {
            return Ok(None);
        };
        return cur
            .replace_children(
                vec![new_child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .map(Some);
    }

    if (cur.name() == "CoalesceBatchesExec"
        || downcast_plan::<RepartitionExec>(&cur).is_some()
        || downcast_plan::<CoalescePartitionsExec>(&cur).is_some())
        && cur.children().len() == 1
    {
        let child = Arc::clone(cur.children()[0]);
        return try_attach_zone_sort_single_partition(child, projected_col_idx, options);
    }

    Ok(None)
}
