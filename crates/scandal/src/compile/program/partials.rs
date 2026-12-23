//! Aggregate partials are indexed by output measure, even for repeated inputs.

use crate::plan::{AggRequest, DynamicExprUpdates, Emit};
use vortex_array::aggregate_fn::fns::first::First;
use vortex_array::aggregate_fn::fns::last::Last;

use super::ScanProgram;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PartialMergeStrategy {
    Reorderable,
    /// Source order is part of the state during execution. Untagged
    /// Vortex partials must still be combined in physical order.
    Positioned,
    Ordered,
    NeedsProof,
}

impl PartialMergeStrategy {
    fn for_request(req: &AggRequest, accepts: impl FnOnce(&AggRequest) -> bool) -> Self {
        if req.permits_reordered_partials() || accepts(req) {
            Self::Reorderable
        } else if req.func().is::<First>() || req.func().is::<Last>() {
            Self::Positioned
        } else if req.permits_concatenated_partials() {
            Self::Ordered
        } else {
            Self::NeedsProof
        }
    }
}

/// Merge order and input stability are independent. Even a commutative
/// accumulator cannot reuse a partial computed for a different generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct AggregatePartialPolicy {
    merge_strategy: PartialMergeStrategy,
    stable_input: bool,
}

impl AggregatePartialPolicy {
    pub(super) const fn is_stable_input(&self) -> bool {
        self.stable_input
    }

    pub(super) fn compile(emit: &Emit) -> Box<[Self]> {
        emit.aggregates()
            .iter()
            .map(|req| Self {
                merge_strategy: PartialMergeStrategy::for_request(req, |_| false),
                stable_input: req.input().and_then(DynamicExprUpdates::new).is_none(),
            })
            .collect()
    }
}

impl ScanProgram {
    pub(crate) fn set_reorderable_aggregates(&mut self, accepts: impl Fn(&AggRequest) -> bool) {
        let requests = self.emit.aggregates();
        for (policy, req) in self.partials.iter_mut().zip(requests) {
            policy.merge_strategy = PartialMergeStrategy::for_request(req, &accepts);
        }
    }

    pub(crate) fn needs_source_positions(&self) -> bool {
        self.is_scalar_aggregate()
            && self
                .partials
                .iter()
                .any(|p| p.merge_strategy == PartialMergeStrategy::Positioned)
    }

    pub(crate) fn partial_merge_strategy(&self, slot: usize) -> PartialMergeStrategy {
        self.partials[slot].merge_strategy
    }

    /// The input admits metadata substitution, subject to order and coverage.
    pub(crate) fn has_stable_aggregate_input(&self, slot: usize) -> bool {
        self.partials[slot].stable_input
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::aggregate_fn::combined::PairOptions;
    use vortex_array::aggregate_fn::fns::all_null::AllNull;
    use vortex_array::aggregate_fn::fns::first::First;
    use vortex_array::aggregate_fn::fns::mean::Mean;
    use vortex_array::aggregate_fn::fns::sum::Sum;
    use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
    use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions, NumericalAggregateOpts};
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::expr::BoundExpression;
    use vortex_error::VortexResult;
    use vortex_expr::root;

    use crate::operator::scan::ScanRequest;
    use crate::plan::{AggRequest, CompareOperator, Emit, dynamic, gt, lit};

    #[test]
    fn ordered_merges_preserve_first_but_can_hide_sum_overflow() {
        let opts = NumericalAggregateOpts::default();
        let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
        let mut measures = vec![
            AggRequest::root(dtype.clone(), First.bind(EmptyOptions)),
            AggRequest::row_count(),
            AggRequest::root(
                DType::Primitive(PType::U64, Nullability::Nullable),
                Sum.bind(opts),
            ),
        ];
        let ordered = ScanRequest::new(None, Emit::scalar_aggregate(measures.clone()))
            .for_expansion(crate::compile::EvidenceEvaluator::default_session());
        assert!(ordered.can_concatenate_all());
        assert!(!ordered.can_reorder_all());
        assert!(ordered.can_reorder_slot(2));
        measures.extend([
            AggRequest::root(dtype.clone(), Sum.bind(opts)),
            AggRequest::root(dtype.clone(), SumV2.bind(opts)),
            AggRequest::root(dtype, Mean::combined().bind(PairOptions(opts, opts))),
            AggRequest::root(
                DType::Primitive(PType::F64, Nullability::Nullable),
                Sum.bind(opts),
            ),
        ]);
        let mixed = ScanRequest::new(None, Emit::scalar_aggregate(measures))
            .for_expansion(crate::compile::EvidenceEvaluator::default_session());
        assert!(!mixed.can_concatenate_all());
        for slot in 0..7 {
            assert_eq!(
                mixed.partial_merge_strategy(slot) != super::PartialMergeStrategy::NeedsProof,
                slot < 3
            );
        }
    }

    #[test]
    fn declarations_are_local_to_filtered_request_clones() -> VortexResult<()> {
        let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
        let aggs = vec![
            AggRequest::root(dtype.clone(), First.bind(EmptyOptions)),
            AggRequest::row_count(),
            AggRequest::root(dtype.clone(), AllNull.bind(EmptyOptions)),
            AggRequest::root(dtype.clone(), SumV2.bind(NumericalAggregateOpts::default())),
        ];
        for emit in [
            Emit::scalar_aggregate(aggs.clone()),
            Emit::Aggregate {
                keys: vec![BoundExpression::new_root(dtype.clone())],
                measures: aggs,
            },
        ] {
            let base = ScanRequest::new(Some(gt(root(), lit(0_i64)).bind(&dtype)?), emit);
            let request = base
                .clone()
                .with_reorderable_aggregates(|req| req.func().is::<AllNull>())
                .for_expansion(crate::compile::EvidenceEvaluator::default_session());
            assert!(!request.can_reorder_all());
            assert!(!request.can_reorder_slot(0));
            assert!(request.can_reorder_slot(1));
            assert!(request.can_reorder_slot(2));
            assert!(!request.can_reorder_slot(3));
            assert!(
                !base
                    .for_expansion(crate::compile::EvidenceEvaluator::default_session())
                    .can_reorder_slot(2)
            );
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
        let request = ScanRequest::new(
            None,
            Emit::scalar_aggregate(vec![
                AggRequest::expr(input, AllNull.bind(EmptyOptions)),
                AggRequest::row_count(),
            ]),
        )
        .with_reorderable_aggregates(|req| req.func().is::<AllNull>());
        assert!(
            request
                .for_expansion(crate::compile::EvidenceEvaluator::default_session())
                .can_reorder_all()
        );
        assert!(!request.program.has_stable_aggregate_input(0));
        assert!(request.program.has_stable_aggregate_input(1));
        Ok(())
    }
}
