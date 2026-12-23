//! Sorted semi/anti-join probe pushdown rule ([`SortedProbeJoinRule`]) over [`ScandalExec`].

use std::any::Any;
use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{NullEquality, Result as DFResult};
use datafusion::logical_expr::JoinType;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, Partitioning, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use scandal::operator::probe::MatchMode;
use scandal::plan::FieldOrdinal;

use super::{downcast_plan, peel_coop};
use crate::exec::ScandalExec;
use crate::expr::is_pure_dynamic_filter;
use crate::probe_exec::ScandalSortedProbeExec;

/// Rewrites `HashJoinExec(LeftSemi | LeftAnti | RightSemi | RightAnti)` against a declared-sorted
/// [`ScandalExec`] (`ScandalTableConfig::with_sort_order`) onto [`ScandalSortedProbeExec`].
#[derive(Debug, Default, Clone)]
pub struct SortedProbeJoinRule;

impl SortedProbeJoinRule {
    /// Creates a new [`SortedProbeJoinRule`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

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
            if hj.fetch().is_some()
                || hj.filter().is_some()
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

            if scandal_exec.is_lazy_files()
                || !scandal_exec.pushed_predicates().is_empty()
                || scandal_exec.limit().is_some()
            {
                return Ok(Transformed::no(node));
            }

            let Some(scan_proj) = scandal_exec.table_slot_projection() else {
                return Ok(Transformed::no(node));
            };
            let Some(&table_key_idx) = scan_proj.get(probe_col_expr.index()) else {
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
                FieldOrdinal(table_key_idx),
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

type PushedSortSpec = Option<(LexOrdering, Option<usize>)>;

fn peel_to_scandal_exec_with_sort(
    plan: &Arc<dyn ExecutionPlan>,
) -> Option<(Arc<ScandalExec>, PushedSortSpec)> {
    let mut cur = Arc::clone(plan);
    let mut pushed_sort: Option<(LexOrdering, Option<usize>)> = None;
    loop {
        cur = peel_coop(&cur);
        if cur.fetch().is_some() {
            return None;
        }
        if let Some(scandal) = (cur.as_ref() as &dyn Any).downcast_ref::<ScandalExec>() {
            scandal.table_slot_projection()?;
            return Some((Arc::new(scandal.clone_clean_for_probe()), pushed_sort));
        }
        if let Some(sort_exec) = downcast_plan::<SortExec>(&cur) {
            // Never hoist `SortExec(fetch = Some(k))` above a Semi/Anti join:
            // `TopK(T) SEMI JOIN K != TopK(T SEMI JOIN K)`.
            if pushed_sort.is_some() {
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
