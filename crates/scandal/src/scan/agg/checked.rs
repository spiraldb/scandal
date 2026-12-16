//! Preserve checked i64 prefixes across batch and encoding boundaries.

use vortex_array::aggregate_fn::combined::{Combined, PairOptions};
use vortex_array::aggregate_fn::fns::mean::Mean;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::arrays::{Constant, Primitive, PrimitiveArray};
use vortex_array::dtype::{DType, PType};
use vortex_array::stats::{Stat, StatsProviderExt};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;

use super::AccumulatorSlot;
use crate::plan::{AccumulatorRef, AggregateFnRef};

impl AccumulatorSlot {
    pub(super) fn accumulator(
        func: &AggregateFnRef,
        dtype: &DType,
    ) -> VortexResult<AccumulatorRef> {
        // Vortex's legacy Stat::Sum bridge reduces each batch from zero.
        // NaN policy is immaterial for integers, so select the uncached
        // accumulator internally, including the Sum nested inside Mean.
        if matches!(dtype, DType::Primitive(PType::I64, _)) {
            let uncached = NumericalAggregateOpts::include_nans();
            if func.is::<Sum>() {
                return Sum.bind(uncached).accumulator(dtype);
            }
            if let Some(opts) = func.as_opt::<Combined<Mean>>() {
                return Mean::combined()
                    .bind(PairOptions(uncached, opts.1))
                    .accumulator(dtype);
            }
        }
        func.accumulator(dtype)
    }

    pub(super) fn accumulate(
        func: &AggregateFnRef,
        acc: &mut AccumulatorRef,
        batch: ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        if !matches!(batch.dtype(), DType::Primitive(PType::I64, _))
            || batch.is::<Primitive>()
            || !(func.is::<Sum>() || func.is::<SumV2>() || func.is::<Combined<Mean>>())
        {
            return acc.accumulate(&batch, ctx);
        }

        if let Some(constant) = batch.as_opt::<Constant>() {
            // A representable constant product is monotone and safe to append.
            // If it overflows in isolation, apply two equal halves and the
            // odd tail. If even a half overflows, the total magnitude is at
            // least 2^64, so no incoming i64 prefix could have rescued it.
            let len = batch.len();
            if let Some(value) = constant.scalar().as_primitive().as_::<i64>()
                && i64::try_from(len)
                    .ok()
                    .and_then(|n| value.checked_mul(n))
                    .is_none()
            {
                let half = batch.slice(0..len / 2)?;
                acc.accumulate(&half, ctx)?;
                acc.accumulate(&half, ctx)?;
                if !len.is_multiple_of(2) {
                    acc.accumulate(&batch.slice(0..1)?, ctx)?;
                }
                return Ok(());
            }
            return acc.accumulate(&batch, ctx);
        }

        // Resident extrema bound every prefix, including a reduction from
        // zero inside an encoding kernel. Never scan for missing statistics.
        let stats = batch.statistics();
        if let (Some(lo), Some(hi)) = (
            stats.get_as::<i64>(Stat::Min).into_inner(),
            stats.get_as::<i64>(Stat::Max).into_inner(),
        ) && lo <= hi
        {
            let state = acc.partial_scalar()?;
            let sum = state.as_struct_opt().and_then(|s| s.field("sum"));
            if let Some(prefix) = sum
                .as_ref()
                .unwrap_or(&state)
                .as_primitive_opt()
                .and_then(|p| p.as_::<i64>())
            {
                let n = batch.len() as i128;
                if i128::from(prefix.min(0)) + n * i128::from(lo.min(0)) >= i128::from(i64::MIN)
                    && i128::from(prefix.max(0)) + n * i128::from(hi.max(0)) <= i128::from(i64::MAX)
                {
                    return acc.accumulate(&batch, ctx);
                }
            }
        }

        // Encoding kernels can return an isolated partial. Give the primitive
        // kernel the running state so cancellation cannot hide an overflow.
        let values = batch.execute::<PrimitiveArray>(ctx)?;
        acc.accumulate(&values.into_array(), ctx)
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::arrays::{ConstantArray, DictArray};
    use vortex_array::scalar::Scalar;
    use vortex_array::stats::Precision;

    use super::*;
    use crate::compile::EvidenceEvaluator;
    use crate::plan::AggRequest;
    use crate::scan::agg::AccumulatorSet;

    #[test]
    fn independent_states_cannot_hide_an_overflow_or_drain_a_sibling() -> VortexResult<()> {
        let prefix = PrimitiveArray::from_iter([i64::MAX]).into_array();
        let suffix = PrimitiveArray::from_iter([1_i64, -1]).into_array();
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let opts = NumericalAggregateOpts::default();
        for func in [
            Sum.bind(opts),
            SumV2.bind(opts),
            Mean::combined().bind(PairOptions(opts, opts)),
        ] {
            let requests = [
                AggRequest::row_count(),
                AggRequest::root(prefix.dtype().clone(), func),
            ];
            let mut a = AccumulatorSet::try_new(&requests)?;
            let mut b = AccumulatorSet::try_new(&requests)?;
            a.accumulate_batch(&prefix, &mut ctx)?;
            b.accumulate_batch(&suffix, &mut ctx)?;
            let before = (a.export_partials()?, b.export_partials()?);
            assert!(a.merge_from(&mut b).is_err());
            assert!(a.merge_slot_from(1, &mut b, 1).is_err());
            assert!(a.merge_partial(1, before.1[1].as_ref().unwrap()).is_err());
            assert_eq!((a.export_partials()?, b.export_partials()?), before);
            let mut host = AccumulatorSet::try_new(&requests)?;
            host.merge_from(&mut a)?;
            host.merge_from(&mut a)?;
            assert_eq!(host.export_partials()?, before.0);
            host.accumulate_batch(&suffix, &mut ctx)?;
            if requests[1].func().is::<Sum>() || requests[1].func().is::<SumV2>() {
                assert!(host.finish().is_err());
            }
        }
        Ok(())
    }

    fn reduce(func: AggregateFnRef, first: i64, rest: &ArrayRef) -> VortexResult<Scalar> {
        let prefix = PrimitiveArray::from_iter([first]).into_array();
        let requests = [AggRequest::root(prefix.dtype().clone(), func)];
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let mut state = AccumulatorSet::try_new(&requests)?;
        state.accumulate_batch(&prefix, &mut ctx)?;
        state.accumulate_batch(rest, &mut ctx)?;
        Ok(state.finish()?.remove(0))
    }

    #[test]
    fn compressed_bounds_must_include_the_incoming_prefix() -> VortexResult<()> {
        let opts = NumericalAggregateOpts::default();
        let codes = PrimitiveArray::from_iter([0u8, 1]).into_array();
        let values = PrimitiveArray::from_iter([1i64, -1]).into_array();
        let rest = DictArray::try_new(codes, values)?.into_array();
        rest.statistics().set(Stat::Min, Precision::exact(-1i64));
        rest.statistics().set(Stat::Max, Precision::exact(1i64));
        for sum in [Sum.bind(opts), SumV2.bind(opts)] {
            assert_eq!(
                reduce(sum.clone(), 17, &rest)?.as_primitive().as_::<i64>(),
                Some(17)
            );
            assert!(
                reduce(sum, i64::MAX, &rest)
                    .unwrap_err()
                    .to_string()
                    .contains("overflow")
            );
        }
        let mean = Mean::combined().bind(PairOptions(opts, opts));
        assert!(reduce(mean, i64::MAX, &rest)?.is_null());
        Ok(())
    }

    #[test]
    fn cancellation_inside_a_batch_cannot_hide_prefix_overflow() -> VortexResult<()> {
        let opts = NumericalAggregateOpts::default();
        for (prefix, delta) in [(i64::MAX, 1_i64), (i64::MIN, -1)] {
            let rest = PrimitiveArray::from_iter([delta, -delta]).into_array();
            for sum in [Sum.bind(opts), SumV2.bind(opts)] {
                let err = reduce(sum, prefix, &rest).unwrap_err();
                assert!(err.to_string().contains("overflow"));
            }
            let mean = Mean::combined().bind(PairOptions(opts, opts));
            assert!(reduce(mean, prefix, &rest)?.is_null());
        }
        Ok(())
    }

    #[test]
    fn constant_product_can_overflow_without_any_prefix_overflow() -> VortexResult<()> {
        let opts = NumericalAggregateOpts::default();
        for (prefix, value, count, expected) in [
            (i64::MAX, -i64::MAX, 2, -i64::MAX),
            (i64::MIN, 1_i64 << 62, 3, 1_i64 << 62),
        ] {
            let rest = ConstantArray::new(Scalar::from(value), count).into_array();
            for sum in [Sum.bind(opts), SumV2.bind(opts)] {
                let result = reduce(sum, prefix, &rest)?;
                assert_eq!(result.as_primitive().as_::<i64>(), Some(expected));
            }
            let mean = Mean::combined().bind(PairOptions(opts, opts));
            let result = reduce(mean, prefix, &rest)?;
            assert_eq!(
                result.as_primitive().as_::<f64>(),
                Some(expected as f64 / (count + 1) as f64)
            );
        }
        Ok(())
    }
}
