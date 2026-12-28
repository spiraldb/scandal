//! Preserve input coordinates while removing row operators below a reduction.
use super::NextExec;
use datafusion::physical_expr::PhysicalExpr;
use scandal_datafusion::rules::aggregate::AggregateSource;
use scandal_datafusion::{TranslatedFilter, translate_physical_expr};
use std::sync::Arc;
impl NextExec {
    pub(super) fn exact_input(
        self: Arc<Self>,
        rows: Option<std::ops::Range<usize>>,
        filter: Option<&Arc<dyn PhysicalExpr>>,
    ) -> Option<Arc<Self>> {
        let mut next = self.fresh();
        if self.positioned() || self.top_n.is_some() {
            return None;
        }
        if let Some(expr) = filter {
            if self.limit.is_some() {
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
            let end = end.min(next.table.0.plan.rows());
            next.aggregate_rows = Some((range.start as u64).min(end)..end);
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
