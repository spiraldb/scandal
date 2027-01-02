//! Physical filters are expressed in the output coordinates of this leaf.
use super::*;
use crate::expr::is_infallible;
use crate::rules::aggregate::substitute_proj_expr;
use crate::{TranslatedFilter, translate_physical_expr};

impl ScandalExec {
    pub(super) fn push_filters(
        &self,
        phase: FilterPushdownPhase,
        result: ChildPushdownResult,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let mut answer =
            FilterPushdownPropagation::with_parent_pushdown_result(vec![
                PushedDown::No;
                result.parent_filters.len()
            ]);
        // A limit shared across partitions is invisible to ExecutionPlan::fetch.
        if self.limit.is_some()
            || self.skip != 0
            || self.aggregate_rows.is_some()
            || self.top_n.is_some()
            || matches!(self.emit, ScanEmit::Aggregate(_))
        {
            return Ok(answer);
        }
        let table = &self.table.0;
        let mut next = self.fresh();
        for (i, incoming) in result.parent_filters.iter().enumerate() {
            let expr = &incoming.filter;
            if phase == FilterPushdownPhase::Pre {
                // Other conjuncts may remain above us. They cannot guard
                // a fallible expression evaluated inside the scan.
                if matches!(self.emit, ScanEmit::Columns) && self.position_slot.is_none() {
                    match translate_physical_expr(
                        expr,
                        &self.projection,
                        &table.schema,
                        &table.session,
                    ) {
                        TranslatedFilter::Exact(p)
                            if is_infallible(p.expr()) && p.bind(table.plan.dtype()).is_ok() =>
                        {
                            answer.filters[i] = PushedDown::Yes;
                            if !next.filters.contains(&p) {
                                next.filters.push(p);
                            }
                        }
                        TranslatedFilter::Inexact(p)
                            if is_infallible(p.expr()) && p.bind(table.plan.dtype()).is_ok() =>
                        {
                            // Keep PushedDown::No so DataFusion retains FilterExec above us,
                            // while attaching the sound over-approximation for zone pruning.
                            let p = p.with_residual();
                            if !next.filters.contains(&p) {
                                next.filters.push(p);
                            }
                        }
                        _ => {}
                    }
                }
                continue;
            }
            // The producer checks the result again, even if its live
            // subscription can be rebound to the scan.
            for leaf in dynamic_conjuncts(expr) {
                if let Some(filter) = self.input_filter(leaf)
                    && !next.dynamic.contains(&filter)
                {
                    next.dynamic.push(filter);
                }
            }
        }
        if next.filters != self.filters || next.dynamic.len() != self.dynamic.len() {
            answer = answer.with_updated_node(Arc::new(next));
        }
        Ok(answer)
    }

    fn input_filter(&self, filter: &Arc<dyn PhysicalExpr>) -> Option<Arc<dyn PhysicalExpr>> {
        let table = &self.table.0;
        let expr = match &self.emit {
            ScanEmit::Columns => match self.position_slot {
                None => Arc::clone(filter),
                Some(pos) => rebind_columns(filter, &self.schema, |i| {
                    (i != pos).then_some(i - usize::from(i > pos))
                })
                .ok()?,
            },
            ScanEmit::Project(project) => {
                let inputs = project
                    .df_projection()
                    .expr()
                    .iter()
                    .map(|p| Arc::clone(&p.expr))
                    .collect::<Vec<_>>();
                substitute_proj_expr(filter, &inputs)?
            }
            ScanEmit::GroupBy(_) | ScanEmit::Unnest(_) => {
                rebind_columns(filter, &table.schema, |i| self.parent_column(i)).ok()?
            }
            ScanEmit::Aggregate(_) => return None,
        };
        remap_physical_expr_to_table(&expr, &self.projection, &table.schema)?;
        Some(expr)
    }

    pub(super) fn parent_column(&self, i: usize) -> Option<usize> {
        match &self.emit {
            ScanEmit::GroupBy(group) => {
                let dtype = self.table.0.plan.dtype();
                let key = group.key_exprs().get(i)?.clone().bind(dtype).ok()?;
                Some(aggregate::top_field_ordinal(&key, dtype)?.0)
            }
            ScanEmit::Unnest(u) => u.parent_table_column(i),
            _ => None,
        }
    }
}
