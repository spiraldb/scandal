//! Custom DataFusion 56 [`PhysicalOptimizerRule`]s for `scandal-datafusion`:
//! 1. [`AggregatePushdownRule`]: Rewrites ungrouped `COUNT(*)`, `COUNT(col)`, `MIN(col)`, `MAX(col)`,
//!    and `SUM(col)` (`AggregateExec` over [`ScandalExec`]) onto [`ScandalAggExec`] (`ScanAggState`).
//! 2. [`NestedFieldProjectionRule`]: Inspects `ProjectionExec` (`get_field` / `col['a']['b']`) over
//!    [`ScandalExec`] and narrows nested `Struct` [`FieldMask`]s so unreferenced sibling sub-fields
//!    incur 0 physical I/O reads while preserving `ScandalExec`'s exact output `RecordBatch` schema.
//! 3. [`TopKZoneOrderRule`]: Reorders zones/RowGroups in [`ScandalExec`] beneath `SortExec(fetch=K)`
//!    in best-first order (`min` ASC / `max` DESC) so DataFusion's TopK `DynamicFilter` tightens on
//!    the first morsel and prunes remaining zones in 0 leaf I/O.
//! 4. `SortedProbeJoinRule` (`#[cfg(feature = "probe")]`): Rewrites `HashJoinExec(LeftSemi | LeftAnti | RightSemi | RightAnti)`
//!    against a declared-sorted [`ScandalExec`] (`ScandalTableConfig::with_sort_order`) onto
//!    `ScandalSortedProbeExec` (`scandal::probe::sorted::SortedProbe`).

use std::any::Any;
use std::sync::Arc;

use arrow_schema::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Result as DFResult, ScalarValue};
use datafusion::execution::SessionStateBuilder;
#[cfg(feature = "probe")]
use datafusion::logical_expr::JoinType;
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::expressions::{Column, Literal};
#[cfg(feature = "probe")]
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_expr::{Partitioning, PhysicalExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::filter::FilterExec;
#[cfg(feature = "probe")]
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use rustc_hash::FxHashMap;
use scandal::plan::{FieldId, FieldMask, FieldPath};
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
        Arc::new(NestedFieldProjectionRule::new()),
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
            ) || scandal_exec.has_deletes()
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
                out_parts,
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
            if scandal.has_deletes()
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
        if scandal.zone_sort_order().is_some() || scandal.has_deletes() {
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

/// Narrows nested `Struct` [`FieldMask`]s on [`ScandalExec`] beneath `ProjectionExec` when SQL
/// projects struct sub-fields via `get_field(col, 'sub')` / `col['sub']['leaf']`, avoiding all
/// physical I/O and decompression on unreferenced sibling struct fields while preserving the exact
/// `RecordBatch` schema expected by upstream `ProjectionExec`.
#[derive(Debug, Default, Clone)]
pub struct NestedFieldProjectionRule;

impl NestedFieldProjectionRule {
    /// Creates a new [`NestedFieldProjectionRule`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl PhysicalOptimizerRule for NestedFieldProjectionRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let transformed = plan.transform_up(|node| {
            if let Some(proj) = downcast_plan::<ProjectionExec>(&node) {
                let mut expr_roots: Vec<Arc<dyn PhysicalExpr>> =
                    proj.expr().iter().map(|pe| Arc::clone(&pe.expr)).collect();
                let Some(new_input) =
                    try_narrow_scandal_nested_fields(Arc::clone(proj.input()), &mut expr_roots)?
                else {
                    return Ok(Transformed::no(node));
                };
                let updated = node.replace_children(
                    vec![new_input],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )?;
                return Ok(Transformed::yes(updated));
            }
            if let Some(agg) = downcast_plan::<AggregateExec>(&node)
                && matches!(
                    *agg.mode(),
                    AggregateMode::Partial
                        | AggregateMode::Single
                        | AggregateMode::SinglePartitioned
                )
            {
                let mut expr_roots: Vec<Arc<dyn PhysicalExpr>> = Vec::new();
                for (ge, _) in agg.group_expr().expr() {
                    expr_roots.push(Arc::clone(ge));
                }
                for ae in agg.aggr_expr() {
                    expr_roots.extend(ae.expressions());
                    for ob in ae.order_bys() {
                        expr_roots.push(Arc::clone(&ob.expr));
                    }
                }
                for fe in agg.filter_expr().iter().flatten() {
                    expr_roots.push(Arc::clone(fe));
                }
                let Some(new_input) =
                    try_narrow_scandal_nested_fields(Arc::clone(agg.input()), &mut expr_roots)?
                else {
                    return Ok(Transformed::no(node));
                };
                let updated = node.replace_children(
                    vec![new_input],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )?;
                return Ok(Transformed::yes(updated));
            }
            Ok(Transformed::no(node))
        })?;
        Ok(transformed.data)
    }

    fn name(&self) -> &str {
        "scandal_nested_field_projection"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[derive(Clone, Debug, Default)]
enum NestedSlotUsage {
    #[default]
    Unused,
    Narrowed(Vec<Vec<String>>),
    Full,
}

impl NestedSlotUsage {
    fn merge_path(&mut self, path: Vec<String>) {
        if path.is_empty() {
            *self = Self::Full;
            return;
        }
        match self {
            Self::Full => {}
            Self::Unused => {
                *self = Self::Narrowed(vec![path]);
            }
            Self::Narrowed(paths) => {
                if !paths.contains(&path) {
                    paths.push(path);
                }
            }
        }
    }

    fn merge_other(&mut self, other: Self) {
        match other {
            Self::Unused => {}
            Self::Full => *self = Self::Full,
            Self::Narrowed(paths) => {
                for p in paths {
                    self.merge_path(p);
                }
            }
        }
    }
}

fn try_narrow_scandal_nested_fields(
    plan: Arc<dyn ExecutionPlan>,
    expr_roots: &mut Vec<Arc<dyn PhysicalExpr>>,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(scandal) = downcast_plan::<ScandalExec>(&plan) {
        return Ok(narrow_scandal_exec(scandal, expr_roots));
    }

    if plan.children().len() != 1 {
        return Ok(None);
    }
    let child = Arc::clone(plan.children()[0]);
    if plan.schema() != child.schema() {
        return Ok(None);
    }

    if matches!(
        plan.name(),
        "CooperativeExec"
            | "BufferExec"
            | "CoalesceBatchesExec"
            | "CoalescePartitionsExec"
            | "GlobalLimitExec"
            | "LocalLimitExec"
    ) {
        let Some(new_child) = try_narrow_scandal_nested_fields(child, expr_roots)? else {
            return Ok(None);
        };
        return plan
            .replace_children(
                vec![new_child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .map(Some);
    }

    if let Some(filter) = downcast_plan::<FilterExec>(&plan) {
        if filter.projection().is_some() {
            return Ok(None);
        }
        expr_roots.push(Arc::clone(filter.predicate()));
        let Some(new_child) = try_narrow_scandal_nested_fields(child, expr_roots)? else {
            return Ok(None);
        };
        return plan
            .replace_children(
                vec![new_child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .map(Some);
    }

    if let Some(rep) = downcast_plan::<RepartitionExec>(&plan) {
        if let Partitioning::Hash(hash_exprs, _) = rep.partitioning() {
            expr_roots.extend(hash_exprs.iter().cloned());
        }
        let Some(new_child) = try_narrow_scandal_nested_fields(child, expr_roots)? else {
            return Ok(None);
        };
        return plan
            .replace_children(
                vec![new_child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .map(Some);
    }

    if let Some(sort) = downcast_plan::<SortExec>(&plan) {
        expr_roots.extend(sort.expr().iter().map(|se| Arc::clone(&se.expr)));
        let Some(new_child) = try_narrow_scandal_nested_fields(child, expr_roots)? else {
            return Ok(None);
        };
        return plan
            .replace_children(
                vec![new_child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .map(Some);
    }

    if let Some(spm) = downcast_plan::<SortPreservingMergeExec>(&plan) {
        expr_roots.extend(spm.expr().iter().map(|se| Arc::clone(&se.expr)));
        let Some(new_child) = try_narrow_scandal_nested_fields(child, expr_roots)? else {
            return Ok(None);
        };
        return plan
            .replace_children(
                vec![new_child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .map(Some);
    }

    Ok(None)
}

fn narrow_scandal_exec(
    scandal: &ScandalExec,
    expr_roots: &[Arc<dyn PhysicalExpr>],
) -> Option<Arc<dyn ExecutionPlan>> {
    if scandal.nested_field_masks().is_some() || scandal.projection().is_empty() {
        return None;
    }
    let proj_schema = scandal.schema();
    if !proj_schema
        .fields()
        .iter()
        .any(|f| matches!(f.data_type(), DataType::Struct(_)))
    {
        return None;
    }

    let mut slot_usage = vec![NestedSlotUsage::Unused; proj_schema.fields().len()];
    for expr in expr_roots {
        record_nested_expr_usage(expr, proj_schema.as_ref(), &mut slot_usage);
    }
    for dyn_expr in scandal.dynamic_filters() {
        record_nested_expr_usage(dyn_expr, proj_schema.as_ref(), &mut slot_usage);
    }

    let mut table_usage: FxHashMap<usize, NestedSlotUsage> = FxHashMap::default();
    for (slot_idx, &tbl_idx) in scandal.projection().iter().enumerate() {
        if let Some(u) = slot_usage.get(slot_idx).cloned() {
            table_usage.entry(tbl_idx).or_default().merge_other(u);
        }
    }

    let mut sorted_tbl_cols = scandal.projection().to_vec();
    sorted_tbl_cols.sort_unstable();
    sorted_tbl_cols.dedup();

    let mut any_narrowed = false;
    let mut masks = Vec::with_capacity(sorted_tbl_cols.len());
    for tbl_idx in sorted_tbl_cols {
        let field = scandal.table_schema().fields().get(tbl_idx)?;
        let col_name = field.name().as_str();
        match (field.data_type(), table_usage.get(&tbl_idx)) {
            (DataType::Struct(_), Some(NestedSlotUsage::Narrowed(paths)))
                if !paths.is_empty() && can_pad_unreferenced_siblings(field.data_type(), paths) =>
            {
                any_narrowed = true;
                for sub_path in paths {
                    let mut fp = FieldPath::from_name(col_name);
                    for seg in sub_path {
                        fp = fp.push(seg.as_str());
                    }
                    masks.push(FieldMask::Prefix(fp));
                }
            }
            _ => {
                masks.push(FieldMask::Prefix(FieldPath::from_name(col_name)));
            }
        }
    }

    if !any_narrowed {
        return None;
    }
    Some(Arc::new(scandal.clone_with_nested_field_masks(masks)))
}

fn can_pad_unreferenced_siblings(struct_dt: &DataType, kept_paths: &[Vec<String>]) -> bool {
    let DataType::Struct(subfields) = struct_dt else {
        return true;
    };
    if kept_paths.iter().any(Vec::is_empty) {
        return true;
    }
    for sf in subfields {
        let mut child_paths: Vec<Vec<String>> = Vec::new();
        let mut matched = false;
        for p in kept_paths {
            if let Some((first, rest)) = p.split_first()
                && first == sf.name()
            {
                matched = true;
                child_paths.push(rest.to_vec());
            }
        }
        if !matched {
            if !crate::exec::can_construct_placeholder_field(sf.as_ref()) {
                return false;
            }
        } else if !can_pad_unreferenced_siblings(sf.data_type(), &child_paths) {
            return false;
        }
    }
    true
}

fn record_nested_expr_usage(
    expr: &Arc<dyn PhysicalExpr>,
    proj_schema: &arrow_schema::Schema,
    usage: &mut [NestedSlotUsage],
) {
    if let Some((slot_idx, path, _)) = try_resolve_get_field_chain(expr, proj_schema) {
        if let Some(slot) = usage.get_mut(slot_idx) {
            slot.merge_path(path);
        }
        return;
    }
    for child in expr.children() {
        record_nested_expr_usage(child, proj_schema, usage);
    }
}

fn try_resolve_get_field_chain<'a>(
    expr: &Arc<dyn PhysicalExpr>,
    proj_schema: &'a arrow_schema::Schema,
) -> Option<(usize, Vec<String>, &'a DataType)> {
    let any_expr = expr.as_ref() as &dyn Any;
    if let Some(col) = any_expr.downcast_ref::<Column>() {
        let idx = col.index();
        let field = proj_schema.fields().get(idx)?;
        return Some((idx, Vec::new(), field.data_type()));
    }
    let sfe = any_expr.downcast_ref::<ScalarFunctionExpr>()?;
    if !sfe.fun().name().eq_ignore_ascii_case("get_field") || sfe.args().len() < 2 {
        return None;
    }
    let (slot_idx, mut path, mut cur_dt) =
        try_resolve_get_field_chain(&sfe.args()[0], proj_schema)?;
    for arg in &sfe.args()[1..] {
        let field_name = extract_utf8_literal(arg)?;
        let DataType::Struct(subfields) = cur_dt else {
            return None;
        };
        let sub_field = subfields.iter().find(|f| f.name() == field_name)?;
        path.push(field_name.to_owned());
        cur_dt = sub_field.data_type();
    }
    Some((slot_idx, path, cur_dt))
}

fn extract_utf8_literal(expr: &Arc<dyn PhysicalExpr>) -> Option<&str> {
    let lit = (expr.as_ref() as &dyn Any).downcast_ref::<Literal>()?;
    match lit.value() {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => Some(s.as_str()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int32Array, RecordBatch, StructArray as ArrowStructArray};
    use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit, UnionFields, UnionMode};
    use datafusion::common::Result as DFResult;

    use super::can_pad_unreferenced_siblings;
    use crate::exec::reconcile_batch;

    #[test]
    fn non_nullable_complex_siblings_pad_cleanly_and_union_falls_back() -> DFResult<()> {
        let map_entries = Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("keys", DataType::Utf8, false),
                    Field::new("values", DataType::Int64, false),
                ]
                .into(),
            ),
            false,
        ));
        let fsl_elem = Arc::new(Field::new("item", DataType::Float32, false));
        let target_subfields: Fields = vec![
            Field::new("zip", DataType::Int32, true),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
            Field::new("dur", DataType::Duration(TimeUnit::Microsecond), false),
            Field::new("coords", DataType::FixedSizeList(fsl_elem, 2), false),
            Field::new("tags", DataType::Map(map_entries, false), false),
            Field::new(
                "dict_cat",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                false,
            ),
        ]
        .into();
        let struct_dt = DataType::Struct(target_subfields);
        let kept = vec![vec!["zip".to_owned()]];
        assert!(can_pad_unreferenced_siblings(&struct_dt, &kept));

        let pruned_fields: Fields = vec![Field::new("zip", DataType::Int32, true)].into();
        let pruned_struct = ArrowStructArray::try_new(
            pruned_fields.clone(),
            vec![Arc::new(Int32Array::from(vec![
                Some(94107),
                None,
                Some(10001),
            ]))],
            None,
        )?;
        let pruned_schema = Arc::new(Schema::new(vec![Field::new(
            "user",
            DataType::Struct(pruned_fields),
            true,
        )]));
        let pruned_batch = RecordBatch::try_new(pruned_schema, vec![Arc::new(pruned_struct)])?;
        let target_schema = Arc::new(Schema::new(vec![Field::new("user", struct_dt, true)]));
        let reconciled = reconcile_batch(pruned_batch, &target_schema, &[0], true)?;
        assert_eq!(reconciled.num_rows(), 3);
        assert_eq!(reconciled.schema(), target_schema);

        // Non-nullable `DataType::Union` unreferenced sibling must soundly return `false` so
        // `NestedFieldProjectionRule` falls back to `Full` instead of failing at execution time.
        let union_fields = UnionFields::from_fields(vec![Field::new("a", DataType::Int32, false)]);
        let unsupported_dt = DataType::Struct(
            vec![
                Field::new("zip", DataType::Int32, true),
                Field::new(
                    "exotic_union",
                    DataType::Union(union_fields, UnionMode::Dense),
                    false,
                ),
            ]
            .into(),
        );
        assert!(!can_pad_unreferenced_siblings(&unsupported_dt, &kept));

        // If `exotic_union` IS referenced (not synthesized), narrowing other siblings remains valid!
        let kept_with_union = vec![vec!["zip".to_owned()], vec!["exotic_union".to_owned()]];
        assert!(can_pad_unreferenced_siblings(
            &unsupported_dt,
            &kept_with_union
        ));

        // Non-nullable `FixedSizeList(elem, 0)` cannot construct a non-zero-length dummy array
        // without violating Arrow invariants, so it must return `false` and fall back to `Full`.
        let zero_fsl_dt = DataType::Struct(
            vec![
                Field::new("zip", DataType::Int32, true),
                Field::new(
                    "zero_coords",
                    DataType::FixedSizeList(
                        Arc::new(Field::new("item", DataType::Float32, false)),
                        0,
                    ),
                    false,
                ),
            ]
            .into(),
        );
        assert!(!can_pad_unreferenced_siblings(&zero_fsl_dt, &kept));
        Ok(())
    }
}
