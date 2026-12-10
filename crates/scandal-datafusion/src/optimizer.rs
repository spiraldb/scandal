//! Custom DataFusion 56 [`PhysicalOptimizerRule`]s and safe-by-default [`ScandalOptimizerRules`]
//! bundle for `scandal-datafusion`:
//! 1. [`ScandalUnnestRule`]: Rewrites `UnnestExec` (+ surrounding subfield projections and
//!    element/mixed filters) over [`ScandalExec`] onto [`ScandalUnnestExec`](crate::ScandalUnnestExec)
//!    (`Emit::Unnest`).
//! 2. [`NestedFieldProjectionRule`]: Inspects `ProjectionExec` / `AggregateExec` (`get_field` /
//!    `col['a']['b']`) over [`ScandalExec`] and narrows nested `Struct` `FieldMask`s so
//!    unreferenced sibling sub-fields incur 0 physical I/O reads while preserving `ScandalExec`'s
//!    exact output `RecordBatch` schema.
//! 3. [`TopKZoneOrderRule`]: Reorders zones/RowGroups in [`ScandalExec`] beneath `SortExec(fetch=K)`
//!    in best-first order (`min` ASC / `max` DESC) so DataFusion's TopK `DynamicFilter` tightens on
//!    the first morsel and prunes remaining zones in 0 leaf I/O.
//! 4. `SortedProbeJoinRule` (`#[cfg(feature = "probe")]`): Rewrites
//!    `HashJoinExec(LeftSemi | LeftAnti | RightSemi | RightAnti)` against a declared-sorted
//!    [`ScandalExec`] (`ScandalTableConfig::with_sort_order`) onto `ScandalSortedProbeExec`
//!    (`scandal::probe::sorted::SortedProbe`).
//! 5. [`AggregatePushdownRule`]: Rewrites ungrouped `COUNT(*)`, `COUNT(expr)`, `MIN(expr)`,
//!    `MAX(expr)`, `SUM(expr)`, and `AVG(expr)` (`AggregateExec` over [`ScandalExec`]) onto
//!    [`ScandalAggExec`](crate::ScandalAggExec), and single-key `DISTINCT` / `GROUP BY` onto
//!    [`ScandalGroupByExec`](crate::ScandalGroupByExec).

use std::any::Any;
use std::sync::Arc;

use arrow_schema::DataType;
#[cfg(feature = "probe")]
use datafusion::common::NullEquality;
use datafusion::common::Result as DFResult;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::execution::SessionStateBuilder;
#[cfg(feature = "probe")]
use datafusion::logical_expr::JoinType;
use datafusion::physical_expr::expressions::Column;
#[cfg(feature = "probe")]
use datafusion::physical_expr::{LexOrdering, Partitioning, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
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

pub use crate::agg_pushdown::AggregatePushdownRule;
use crate::exec::ScandalExec;
#[cfg(feature = "probe")]
use crate::expr::is_pure_dynamic_filter;
pub use crate::nested_proj::NestedFieldProjectionRule;
#[cfg(feature = "probe")]
use crate::probe_exec::ScandalSortedProbeExec;
#[cfg(feature = "probe")]
use crate::provider::ScandalFormat;
pub use crate::unnest::ScandalUnnestRule;

/// Hardened, safe-by-default physical optimizer rule bundle for [`ScandalExec`].
///
/// Installs ScanDAL's format-agnostic rules in two coordinated phases around DataFusion's built-in
/// `PushdownSort` and `FilterPushdown(post_optimization)` passes:
/// 1. **Pre-`PushdownSort` / Pre-`FilterPushdown(Post)`**:
///    - [`ScandalUnnestRule`]: fuses `UnnestExec` pipelines into [`ScandalUnnestExec`](crate::ScandalUnnestExec)
///      so `FilterPushdown(Post)` propagates upstream join `DynamicFilter`s onto parent columns.
///    - `SortedProbeJoinRule` (`#[cfg(feature = "probe")]`): rewrites sorted semi/anti-joins before
///      `PushdownSort` pushes `SortExec` into `HashJoinExec` children.
///    - [`TopKZoneOrderRule`]: reorders zones best-first before `FilterPushdown(Post)` wires
///      `SortExec`'s TopK `DynamicFilterPhysicalExpr` onto [`ScandalExec`].
/// 2. **Post-`FilterPushdown(Post)`**:
///    - [`NestedFieldProjectionRule`]: narrows `Struct` `FieldMask`s after runtime `DynamicFilter`s
///      are attached to [`ScandalExec`].
///    - [`AggregatePushdownRule`]: rewrites ungrouped aggregates onto [`ScandalAggExec`](crate::ScandalAggExec)
///      and compressed `DISTINCT` / `GROUP BY` onto [`ScandalGroupByExec`](crate::ScandalGroupByExec)
///      after all static and dynamic filters have settled.
#[derive(Debug, Clone)]
pub struct ScandalOptimizerRules {
    enable_unnest_pushdown: bool,
    enable_nested_field_projection: bool,
    enable_topk_zone_order: bool,
    #[cfg(feature = "probe")]
    enable_sorted_probe_join: bool,
    enable_aggregate_pushdown: bool,
}

impl Default for ScandalOptimizerRules {
    fn default() -> Self {
        Self::new()
    }
}

impl ScandalOptimizerRules {
    /// Returns the hardened safe-by-default [`ScandalOptimizerRules`] bundle with all rules enabled.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            enable_unnest_pushdown: true,
            enable_nested_field_projection: true,
            enable_topk_zone_order: true,
            #[cfg(feature = "probe")]
            enable_sorted_probe_join: true,
            enable_aggregate_pushdown: true,
        }
    }

    /// Toggles [`ScandalUnnestRule`] (default: `true`).
    #[must_use]
    pub const fn with_unnest_pushdown(mut self, enabled: bool) -> Self {
        self.enable_unnest_pushdown = enabled;
        self
    }

    /// Toggles [`NestedFieldProjectionRule`] (default: `true`).
    #[must_use]
    pub const fn with_nested_field_projection(mut self, enabled: bool) -> Self {
        self.enable_nested_field_projection = enabled;
        self
    }

    /// Toggles [`TopKZoneOrderRule`] (default: `true`).
    #[must_use]
    pub const fn with_topk_zone_order(mut self, enabled: bool) -> Self {
        self.enable_topk_zone_order = enabled;
        self
    }

    /// Toggles `SortedProbeJoinRule` (`#[cfg(feature = "probe")]`, default: `true`).
    #[cfg(feature = "probe")]
    #[must_use]
    pub const fn with_sorted_probe_join(mut self, enabled: bool) -> Self {
        self.enable_sorted_probe_join = enabled;
        self
    }

    /// Toggles [`AggregatePushdownRule`] (default: `true`).
    #[must_use]
    pub const fn with_aggregate_pushdown(mut self, enabled: bool) -> Self {
        self.enable_aggregate_pushdown = enabled;
        self
    }

    /// Returns all active [`PhysicalOptimizerRule`] instances in execution order.
    #[must_use]
    pub fn rules(&self) -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
        let mut out: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> = Vec::with_capacity(5);
        if self.enable_unnest_pushdown {
            out.push(Arc::new(ScandalUnnestRule::new()));
        }
        #[cfg(feature = "probe")]
        if self.enable_sorted_probe_join {
            out.push(Arc::new(SortedProbeJoinRule::new()));
        }
        if self.enable_topk_zone_order {
            out.push(Arc::new(TopKZoneOrderRule::new()));
        }
        if self.enable_nested_field_projection {
            out.push(Arc::new(NestedFieldProjectionRule::new()));
        }
        if self.enable_aggregate_pushdown {
            out.push(Arc::new(AggregatePushdownRule::new()));
        }
        out
    }

    /// Installs the enabled rules onto `rules` at the exact pre/post `FilterPushdown` positions.
    pub fn install_into(&self, rules: &mut Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>) {
        let mut pre_rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> =
            Vec::with_capacity(3);
        if self.enable_unnest_pushdown {
            pre_rules.push(Arc::new(ScandalUnnestRule::new()));
        }
        #[cfg(feature = "probe")]
        if self.enable_sorted_probe_join {
            pre_rules.push(Arc::new(SortedProbeJoinRule::new()));
        }
        if self.enable_topk_zone_order {
            pre_rules.push(Arc::new(TopKZoneOrderRule::new()));
        }

        let pre_pos = rules
            .iter()
            .position(|r| r.name() == "PushdownSort")
            .or_else(|| {
                rules.iter().rposition(|r| {
                    let n = r.name();
                    n.eq_ignore_ascii_case("filter_pushdown")
                        || n.eq_ignore_ascii_case("FilterPushdown(Post)")
                })
            })
            .unwrap_or(rules.len());
        rules.splice(pre_pos..pre_pos, pre_rules);

        let mut post_rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> =
            Vec::with_capacity(2);
        if self.enable_nested_field_projection {
            post_rules.push(Arc::new(NestedFieldProjectionRule::new()));
        }
        if self.enable_aggregate_pushdown {
            post_rules.push(Arc::new(AggregatePushdownRule::new()));
        }

        let post_pos = rules
            .iter()
            .rposition(|r| {
                let n = r.name();
                n.eq_ignore_ascii_case("filter_pushdown")
                    || n.eq_ignore_ascii_case("FilterPushdown(Post)")
            })
            .map_or(rules.len(), |idx| idx + 1);
        rules.splice(post_pos..post_pos, post_rules);
    }

    /// Registers all enabled rules onto a DataFusion [`SessionStateBuilder`].
    #[must_use]
    pub fn register(&self, mut builder: SessionStateBuilder) -> SessionStateBuilder {
        let mut base = builder.physical_optimizers().take().unwrap_or_default();
        self.install_into(&mut base.rules);
        builder.with_physical_optimizer_rules(base.rules)
    }
}

/// Returns the hardened safe-by-default `scandal-datafusion` [`PhysicalOptimizerRule`] list.
#[must_use]
pub fn scandal_optimizer_rules() -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
    ScandalOptimizerRules::default().rules()
}

/// Extension trait on DataFusion's [`SessionStateBuilder`] installing the safe-by-default
/// `scandal-datafusion` physical optimizer rules in canonical phase order.
pub trait SessionStateBuilderExt {
    /// Installs [`ScandalOptimizerRules::default()`] onto `self`.
    #[must_use]
    fn with_scandal_optimizer_rules(self) -> SessionStateBuilder;
}

impl SessionStateBuilderExt for SessionStateBuilder {
    fn with_scandal_optimizer_rules(self) -> SessionStateBuilder {
        ScandalOptimizerRules::default().register(self)
    }
}

/// Registers all hardened safe-by-default `scandal-datafusion` [`PhysicalOptimizerRule`]s onto a
/// DataFusion [`SessionStateBuilder`].
#[must_use]
pub fn register_scandal_rules(builder: SessionStateBuilder) -> SessionStateBuilder {
    ScandalOptimizerRules::default().register(builder)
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
                            && let Some(updated_input) = try_attach_zone_sort(
                                Arc::clone(sort_exec.input()),
                                col.index(),
                                primary_sort.options,
                            )?
                        {
                            let updated_sort = Arc::ptr_eq(sort_exec.input(), &updated_input);
                            if !updated_sort {
                                let new_sort = Arc::new(
                                    SortExec::new(sort_exec.expr().clone(), updated_input)
                                        .with_fetch(Some(sort_fetch))
                                        .with_preserve_partitioning(
                                            sort_exec.preserve_partitioning(),
                                        ),
                                );
                                let updated_spm = node.replace_children(
                                    vec![new_sort],
                                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                                )?;
                                return Ok(Transformed::yes(updated_spm));
                            }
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

            let Some(rewritten_input) = try_attach_zone_sort(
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
            if hj.filter().is_some()
                || hj.on().len() != 1
                || hj.null_equality() == NullEquality::NullEqualsNull
            {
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
                || scandal_exec.has_file_row_ranges()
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

pub(crate) fn downcast_plan<T: 'static>(plan: &Arc<dyn ExecutionPlan>) -> Option<&T> {
    (plan.as_ref() as &dyn Any).downcast_ref::<T>()
}

pub(crate) fn peel_coop(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let mut cur = Arc::clone(plan);
    while (cur.name() == "CooperativeExec" || cur.name() == "BufferExec")
        && cur.children().len() == 1
    {
        let next = Arc::clone(cur.children()[0]);
        cur = next;
    }
    cur
}

pub(crate) const fn supports_minmax_or_count_col(dt: &DataType) -> bool {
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
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
    )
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
            let scandal = (*Arc::downcast::<ScandalExec>(cloned).ok()?).clone_clean_for_probe();
            return Some((Arc::new(scandal), pushed_sort));
        }
        if let Some(sort_exec) = downcast_plan::<SortExec>(&cur) {
            // Never hoist `SortExec(fetch = Some(k))` above a Semi/Anti join:
            // `TopK(T) SEMI JOIN K != TopK(T SEMI JOIN K)`.
            if pushed_sort.is_some() || sort_exec.fetch().is_some() {
                return None;
            }
            pushed_sort = Some((sort_exec.expr().clone(), None));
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

fn try_attach_zone_sort(
    plan: Arc<dyn ExecutionPlan>,
    projected_col_idx: usize,
    options: arrow_schema::SortOptions,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    let cur = peel_coop(&plan);
    if let Some(scandal) = downcast_plan::<ScandalExec>(&cur) {
        if scandal.zone_sort_order().is_some()
            || scandal.has_deletes()
            || scandal.has_file_row_ranges()
            || scandal.limit().is_some()
        {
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
        let target_col = FieldId(table_col_idx);
        if !crate::rules::sort_elim::has_beneficial_topk_zone_separation(
            scandal, target_col, options,
        ) {
            return Ok(None);
        }
        let updated = scandal.clone_with_zone_sort_and_partitions(
            target_col,
            options,
            scandal.output_partitions(),
        );
        return Ok(Some(Arc::new(updated)));
    }

    if let Some(proj) = downcast_plan::<ProjectionExec>(&cur) {
        let Some(proj_expr) = proj.expr().get(projected_col_idx) else {
            return Ok(None);
        };
        let Some(inner_col) = (proj_expr.expr.as_ref() as &dyn Any).downcast_ref::<Column>() else {
            return Ok(None);
        };
        let Some(new_child) =
            try_attach_zone_sort(Arc::clone(proj.input()), inner_col.index(), options)?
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
        let Some(new_child) = try_attach_zone_sort(child, projected_col_idx, options)? else {
            return Ok(None);
        };
        return cur
            .replace_children(
                vec![new_child],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .map(Some);
    }

    Ok(None)
}
