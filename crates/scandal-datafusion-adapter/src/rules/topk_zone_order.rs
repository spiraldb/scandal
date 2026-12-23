//! TopK zone-ordering hint rule ([`TopKZoneOrderRule`]) over [`ScandalExec`].

use std::any::Any;
use std::sync::Arc;

use datafusion::common::Result as DFResult;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use scandal::plan::FieldOrdinal;

use super::{downcast_plan, has_global_sort_prefix, is_buffer, supports_minmax_or_count_col};
use crate::exec::{ScandalExec, ScandalProjectExec};

/// Asks the scan beneath `SortExec(fetch=K)` to visit promising regions first
/// (`min` ASC / `max` DESC) so the sort can tighten its dynamic filter early.
/// The sort still determines the winners when bounds are missing or arrive late.
#[derive(Debug, Default, Clone)]
pub struct TopKZoneOrderRule;

impl TopKZoneOrderRule {
    /// Creates a new [`TopKZoneOrderRule`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }

    /// A projection between a local sort and its merge preserves row counts.
    /// Follow it to the sort, whose expression is bound against its own input.
    fn hint_sort(
        plan: &Arc<dyn ExecutionPlan>,
        merge: Option<&SortPreservingMergeExec>,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        let input = if let Some(sort) = downcast_plan::<SortExec>(plan) {
            let Some(fetch) = sort.fetch() else {
                return Ok(None);
            };
            if !has_global_sort_prefix(sort, merge) {
                return Ok(None);
            }
            let k = merge
                .and_then(ExecutionPlan::fetch)
                .map_or(fetch, |n| n.min(fetch));
            if !(1..=65_536).contains(&k) {
                return Ok(None);
            }
            let primary = sort.expr().first();
            let Some(col) = (primary.expr.as_ref() as &dyn Any).downcast_ref::<Column>() else {
                return Ok(None);
            };
            try_attach_zone_sort(Arc::clone(sort.input()), col.index(), primary.options)?
        } else if (downcast_plan::<ProjectionExec>(plan).is_some() || is_buffer(plan))
            && plan.fetch().is_none()
            && let [child] = plan.children().as_slice()
        {
            Self::hint_sort(child, merge)?
        } else {
            return Ok(None);
        };
        input
            .map(|input| {
                Arc::clone(plan).replace_children(
                    vec![input],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )
            })
            .transpose()
    }

    /// Resolve the projected key without asking the layout to enumerate its zones.
    /// Ranking changes visit priority only. The global sort still merges all partitions.
    pub(crate) fn hinted_scan(
        scan: &ScandalExec,
        slot: usize,
        options: arrow_schema::SortOptions,
    ) -> Option<ScandalExec> {
        if !scan.can_attach_zone_sort() {
            return None;
        }
        let col = FieldOrdinal(*scan.projection().get(slot)?);
        let field = scan.table_schema().fields().get(col.0)?;
        supports_minmax_or_count_col(field.data_type())
            .then(|| scan.clone_with_zone_sort_order(col, options))
    }
}

impl PhysicalOptimizerRule for TopKZoneOrderRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let transformed = plan.transform_up(|node| {
            if let Some(merge) = downcast_plan::<SortPreservingMergeExec>(&node) {
                if let Some(input) = Self::hint_sort(merge.input(), Some(merge))? {
                    let updated = node.replace_children(
                        vec![input],
                        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                    )?;
                    return Ok(Transformed::yes(updated));
                }
            } else if downcast_plan::<SortExec>(&node).is_some()
                && let Some(updated) = Self::hint_sort(&node, None)?
            {
                return Ok(Transformed::yes(updated));
            }
            Ok(Transformed::no(node))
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

fn try_attach_zone_sort(
    plan: Arc<dyn ExecutionPlan>,
    projected_col_idx: usize,
    options: arrow_schema::SortOptions,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    let cur = plan;
    if cur.fetch().is_some() {
        return Ok(None);
    }
    if let Some(scandal) = downcast_plan::<ScandalExec>(&cur) {
        return Ok(
            TopKZoneOrderRule::hinted_scan(scandal, projected_col_idx, options)
                .map(|scan| Arc::new(scan) as Arc<dyn ExecutionPlan>),
        );
    }

    if let Some(scandal_proj) = downcast_plan::<ScandalProjectExec>(&cur) {
        let Some(proj_expr) = scandal_proj.projection().expr().get(projected_col_idx) else {
            return Ok(None);
        };
        let Some(inner_col) = (proj_expr.expr.as_ref() as &dyn Any).downcast_ref::<Column>() else {
            return Ok(None);
        };
        let Some(hinted) =
            TopKZoneOrderRule::hinted_scan(scandal_proj.source(), inner_col.index(), options)
        else {
            return Ok(None);
        };
        return Ok(Some(
            Arc::new(scandal_proj.with_source(Arc::new(hinted))?) as Arc<dyn ExecutionPlan>
        ));
    }

    if let Some(filter) = downcast_plan::<FilterExec>(&cur) {
        let inner_idx = match filter.projection() {
            Some(proj) => {
                let Some(&idx) = proj.get(projected_col_idx) else {
                    return Ok(None);
                };
                idx
            }
            None => projected_col_idx,
        };
        let Some(new_child) = try_attach_zone_sort(Arc::clone(filter.input()), inner_idx, options)?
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

    if (is_buffer(&cur)
        || cur.name() == "CoalesceBatchesExec"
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
