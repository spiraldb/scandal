//! Preserve input coordinates while removing row operators below a reduction.
use super::{ExecutionPlan, ScandalExec};
use crate::rules::aggregate::AggregateSource;
use crate::{TranslatedFilter, translate_physical_expr};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::limit::GlobalLimitExec;
use std::sync::Arc;
impl ScandalExec {
    pub(crate) fn with_skip(mut self, skip: usize) -> Arc<dyn ExecutionPlan> {
        if skip == 0 {
            return Arc::new(self);
        }
        let plan = &self.table.0.plan;
        if self.filters.is_empty()
            && self.addresses.is_none()
            && (plan.is_dense() || plan.dense_prefix().is_some_and(|n| n >= skip as u64))
        {
            self.skip = skip.min(usize::try_from(plan.rows()).unwrap_or(usize::MAX));
            return Arc::new(self);
        }
        // Count survivors across gaps and deletes. Stop the scan at the end
        // of the prefix and apply the offset once across all partitions.
        let limit = self.limit;
        self.limit = limit.map(|n| n.saturating_add(skip));
        let input = Arc::new(CoalescePartitionsExec::new(Arc::new(self)));
        Arc::new(GlobalLimitExec::new(input, skip, limit))
    }

    pub(super) fn exact_input(
        self: Arc<Self>,
        rows: Option<std::ops::Range<usize>>,
        filter: Option<&Arc<dyn PhysicalExpr>>,
    ) -> Option<Arc<Self>> {
        let mut next = self.fresh();
        if self.positioned()
            || self.top_n.is_some()
            || (self.skip > 0 && self.limit.is_none() && rows.is_none())
        {
            return None;
        }
        if let Some(expr) = filter {
            if self.limit.is_some() || self.skip != 0 {
                return None;
            }
            let table = &next.table.0;
            let TranslatedFilter::Exact(predicate) =
                translate_physical_expr(expr, &next.projection, &table.schema, &table.session)
            else {
                return None;
            };
            predicate.bind(table.plan.dtype()).ok()?;
            // The full residual is still in the FilterExec chain. Once
            // that chain binds exactly, its loose copies are redundant.
            next.filters.retain(|p| !p.has_residual());
            next.filters.push(predicate);
        }
        // A row cap belongs to the input. Never expose it as a fetch
        // on the partials, which have a different cardinality.
        if let Some(range) = rows.or_else(|| self.limit.map(|n| 0..n)) {
            let end = range.end.min(self.limit.unwrap_or(usize::MAX)) as u64;
            let shift = |i: u64| {
                i.saturating_add(self.skip as u64)
                    .min(next.table.0.plan.rows())
            };
            next.aggregate_rows = Some(shift((range.start as u64).min(end))..shift(end));
            next.skip = 0;
            next.limit = None;
        }
        next.can_reduce().then(|| Arc::new(next))
    }

    pub(super) fn needs_survivor_limit(&self) -> bool {
        let Some(range) = &self.aggregate_rows else {
            return false;
        };
        if !self.filters.is_empty() {
            return true;
        }
        if self.table.0.plan.is_dense() || range.start == 0 {
            return false;
        }
        // An offset is a physical address only through the known dense prefix.
        self.table
            .0
            .plan
            .dense_prefix()
            .is_none_or(|end| range.start > end)
    }
}
