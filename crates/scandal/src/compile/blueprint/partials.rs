//! Aggregate partials are indexed by output measure, even for repeated inputs.

use crate::plan::{AggRequest, DynamicExprUpdates, Emit};

use super::Blueprint;

/// Merge order and input stability are independent. Even a commutative
/// accumulator cannot reuse a partial computed for a different generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PartialPolicy {
    reorderable: bool,
    stable_input: bool,
}

impl PartialPolicy {
    pub(super) fn compile(emit: &Emit) -> Box<[Self]> {
        Blueprint::aggregate_requests(emit)
            .iter()
            .map(|req| Self {
                reorderable: req.permits_reordered_partials(),
                stable_input: req
                    .input
                    .as_ref()
                    .and_then(DynamicExprUpdates::new)
                    .is_none(),
            })
            .collect()
    }
}

impl Blueprint {
    /// Declare additional host aggregates that can combine partial states in
    /// arbitrary order, including across a mix of metadata and decoded rows.
    /// The declaration must preserve values, nulls and overflow behavior for
    /// the bound input and function options. Unrecognized functions default
    /// to requiring complete coverage. Replacing the emit resets this decision.
    #[must_use]
    pub fn with_commutative_aggregates(mut self, accepts: impl Fn(&AggRequest) -> bool) -> Self {
        let requests = Self::aggregate_requests(&self.emit);
        for (policy, req) in self.partials.iter_mut().zip(requests) {
            policy.reorderable = req.permits_reordered_partials() || accepts(req);
        }
        self
    }

    /// A single measure may mix partials with decoded rows out of order.
    pub(crate) fn can_reorder_slot(&self, slot: usize) -> bool {
        self.partials[slot].reorderable
    }

    /// Traversal reorders all measures together, including grouped reductions.
    pub(crate) fn can_reorder_all(&self) -> bool {
        self.is_reduction() && self.partials.iter().all(|policy| policy.reorderable)
    }

    /// The input admits metadata substitution, subject to order and coverage.
    pub(crate) fn can_fold_slot(&self, slot: usize) -> bool {
        self.partials[slot].stable_input
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::aggregate_fn::fns::all_null::AllNull;
    use vortex_array::aggregate_fn::fns::first::First;
    use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
    use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions, NumericalAggregateOpts};
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::expr::BoundExpression;
    use vortex_error::VortexResult;
    use vortex_expr::root;

    use super::Blueprint;
    use crate::plan::{AggRequest, CompareOperator, Emit, dynamic, gt, lit};

    #[test]
    fn declarations_follow_measures_across_filter_changes_only() -> VortexResult<()> {
        let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
        let aggs = vec![
            AggRequest::root(dtype.clone(), First.bind(EmptyOptions)),
            AggRequest::row_count(),
            AggRequest::root(dtype.clone(), AllNull.bind(EmptyOptions)),
            AggRequest::root(dtype.clone(), SumV2.bind(NumericalAggregateOpts::default())),
        ];
        for emit in [
            Emit::Aggregate(aggs.clone()),
            Emit::GroupBy {
                keys: vec![BoundExpression::new_root(dtype.clone())],
                aggs,
            },
        ] {
            let bp = Blueprint::compile_emit(None, emit.clone())
                .with_commutative_aggregates(|req| req.func.is::<AllNull>())
                .with_filter(Some(gt(root(), lit(0_i64)).bind(&dtype)?));
            assert!(!bp.can_reorder_all());
            assert!(!bp.can_reorder_slot(0));
            assert!(bp.can_reorder_slot(1));
            assert!(bp.can_reorder_slot(2));
            assert!(!bp.can_reorder_slot(3));
            assert!(!bp.with_emit(emit).can_reorder_slot(2));
        }
        Ok(())
    }

    #[test]
    fn commutative_declaration_cannot_freeze_a_dynamic_input() -> VortexResult<()> {
        let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
        let input = dynamic(
            CompareOperator::Lt,
            || Some(100_i32.into()),
            dtype.clone(),
            true,
            root(),
        )
        .bind(&dtype)?;
        let bp = Blueprint::compile_aggregates(
            None,
            vec![
                AggRequest::expr(input, AllNull.bind(EmptyOptions)),
                AggRequest::row_count(),
            ],
        )
        .with_commutative_aggregates(|req| req.func.is::<AllNull>());
        assert!(bp.can_reorder_all());
        assert!(!bp.can_fold_slot(0));
        assert!(bp.can_fold_slot(1));
        Ok(())
    }
}
