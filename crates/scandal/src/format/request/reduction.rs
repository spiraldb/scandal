//! Merge orders apply to one execution over one physical domain. A compiled
//! expression can run again against a larger or less well known snapshot.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;

use super::ExpansionRequest;
use crate::compile::program::PartialMergeOrder;
use crate::plan::{AggRequest, LazyNode, Plan, SumBounds};

impl ExpansionRequest {
    /// Bind before choosing traversal, driver ownership or partial delivery.
    /// Filtering and deletes can only shrink the set of contributing rows.
    /// Never ask a directory to enumerate children for an arithmetic proof.
    pub(crate) fn bind_reduction(&mut self, root: &Plan) {
        self.bound_merge_orders = None;
        let program = &self.request.program;
        if !program.is_aggregate() {
            return;
        }
        let Some(rows) = root.row_domain().exact_rows() else {
            return;
        };
        let requests = program.aggregates();
        for (slot, request) in requests.iter().enumerate() {
            if program.partial_merge_order(slot) != PartialMergeOrder::NeedsProof
                || !program.has_stable_aggregate_input(slot)
                || !request
                    .input
                    .as_ref()
                    .is_some_and(|input| input.is_root_bound_to(root.dtype()))
            {
                continue;
            }
            if request.permits_permutation_in(rows, |input| integer_bounds(root, input)) {
                let orders = self.bound_merge_orders.get_or_insert_with(|| {
                    (0..requests.len())
                        .map(|i| program.partial_merge_order(i))
                        .collect()
                });
                Arc::make_mut(orders)[slot] = PartialMergeOrder::Reorderable;
            }
        }
    }

    pub(crate) fn partial_merge_order(&self, slot: usize) -> PartialMergeOrder {
        self.bound_merge_orders.as_ref().map_or_else(
            || self.request.program.partial_merge_order(slot),
            |orders| orders[slot],
        )
    }

    pub(crate) fn can_reorder_slot(&self, slot: usize) -> bool {
        self.partial_merge_order(slot) == PartialMergeOrder::Reorderable
    }

    pub(crate) fn can_reorder_all(&self) -> bool {
        self.request.program.is_reduction()
            && (0..self.request.program.aggregates().len()).all(|slot| self.can_reorder_slot(slot))
    }

    pub(crate) fn requires_ordered_reduction(&self) -> bool {
        self.request.program.is_aggregate()
            && (0..self.request.program.aggregates().len()).any(|slot| {
                matches!(
                    self.partial_merge_order(slot),
                    PartialMergeOrder::Ordered | PartialMergeOrder::NeedsProof
                )
            })
    }

    pub(crate) fn can_concatenate_all(&self) -> bool {
        self.request.program.is_reduction()
            && (0..self.request.program.aggregates().len())
                .all(|slot| self.partial_merge_order(slot) != PartialMergeOrder::NeedsProof)
    }

    /// Opening a child and folding its summary must agree on legality.
    pub(crate) fn summary_partial(&self, slot: usize, node: &dyn LazyNode) -> Option<Scalar> {
        if !self.request.program.has_stable_aggregate_input(slot) {
            return None;
        }
        let request = &self.request.program.aggregates()[slot];
        let value = node.exact_summary(request)?;
        if self.partial_merge_order(slot) == PartialMergeOrder::NeedsProof
            && !SumBounds::for_request(request)?.permits_summary(node)
        {
            return None;
        }
        Some(value)
    }
}

/// Limit synchronous planning to resident file metadata. An advisory
/// ranking statistic can describe only a prefix and cannot prove safety.
fn integer_bounds(root: &Plan, input: &BoundExpression) -> Option<(i64, i64)> {
    let Plan::Lazy(node) = root else {
        return None;
    };
    let read = |func| {
        let request = AggRequest::expr(input.clone(), func);
        let value = node.exact_summary_with_budget(&request, 128)?;
        if value.dtype().as_nullable() != input.dtype().as_nullable() {
            return None;
        }
        value.as_primitive_opt()?.as_opt::<i64>()?
    };
    let opts = NumericalAggregateOpts::default();
    Some((read(Min.bind(opts))?, read(Max.bind(opts))?))
}
