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
        } else if req.func.is::<First>() || req.func.is::<Last>() {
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
    pub(super) fn compile(emit: &Emit) -> Box<[Self]> {
        emit.aggregates()
            .iter()
            .map(|req| Self {
                merge_strategy: PartialMergeStrategy::for_request(req, |_| false),
                stable_input: req
                    .input
                    .as_ref()
                    .and_then(DynamicExprUpdates::new)
                    .is_none(),
            })
            .collect()
    }
}

impl ScanProgram {
    /// Permit arbitrary grouping and order of partials for selected measures,
    /// including mixtures of metadata and decoded rows. The host must accept
    /// all such evaluation trees under its SQL semantics. Floating-point sums
    /// can change even between finite, infinite and NaN results. This permission
    /// does not change the accumulator's width or its handling of empty input.
    /// Replacing the emit resets the declaration.
    #[must_use]
    pub fn with_reorderable_aggregates(mut self, accepts: impl Fn(&AggRequest) -> bool) -> Self {
        self.set_reorderable_aggregates(accepts);
        self
    }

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
    use std::sync::Arc;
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

    use super::ScanProgram;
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
        let ordered = ScanRequest::from(Arc::new(ScanProgram::compile_aggregates(
            None,
            measures.clone(),
        )))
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
        let mixed = ScanRequest::from(Arc::new(ScanProgram::compile_aggregates(None, measures)))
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
    fn declarations_follow_measures_across_filter_changes_only() -> VortexResult<()> {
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
            let program = ScanProgram::compile_emit(None, emit.clone())
                .with_reorderable_aggregates(|req| req.func.is::<AllNull>())
                .with_filter(Some(gt(root(), lit(0_i64)).bind(&dtype)?));
            let request = ScanRequest::from(Arc::new(program.clone()))
                .for_expansion(crate::compile::EvidenceEvaluator::default_session());
            assert!(!request.can_reorder_all());
            assert!(!request.can_reorder_slot(0));
            assert!(request.can_reorder_slot(1));
            assert!(request.can_reorder_slot(2));
            assert!(!request.can_reorder_slot(3));
            assert!(
                !ScanRequest::from(Arc::new(program.with_emit(emit)))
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
        let program = ScanProgram::compile_aggregates(
            None,
            vec![
                AggRequest::expr(input, AllNull.bind(EmptyOptions)),
                AggRequest::row_count(),
            ],
        )
        .with_reorderable_aggregates(|req| req.func.is::<AllNull>());
        assert!(
            ScanRequest::from(Arc::new(program.clone()))
                .for_expansion(crate::compile::EvidenceEvaluator::default_session())
                .can_reorder_all()
        );
        assert!(!program.has_stable_aggregate_input(0));
        assert!(program.has_stable_aggregate_input(1));
        Ok(())
    }
}
