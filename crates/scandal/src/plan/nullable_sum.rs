//! SQL SUM has one nullable state. Vortex Sum uses zero for empty, while
//! SumV2 distinguishes empty from overflow. Keep that distinction inside
//! the reducer and raise overflow before publishing a partial.

use vortex_array::aggregate_fn::fns::sum_v2::{SumV2, SumV2Partial};
use vortex_array::aggregate_fn::{
    AggregateArgs, AggregateFnId, AggregateFnVTable, NumericalAggregateOpts,
};
use vortex_array::dtype::{DType, Nullability::NonNullable};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, Columnar, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_session::{VortexSession, registry::CachedId};

#[derive(Clone, Debug)]
pub enum NullableSum {
    /// Merge the exact decimal state before applying the host's result width.
    Exact,
    /// The consumer checks each signed addition at DECIMAL(38, scale).
    CheckedDecimal,
}

type Args<'a> = AggregateArgs<'a, NumericalAggregateOpts>;

impl NullableSum {
    pub(super) const ROW_DIGITS: u8 = u64::MAX.ilog10() as u8 + 1;

    // A decimal total can gain up to twenty digits over a u64 domain.
    // SumV2 adds ten. Supply the other ten without casting input arrays.
    fn state_input(opts: &NumericalAggregateOpts, input: &DType) -> Option<DType> {
        if input.is_decimal() {
            SumV2.return_dtype(opts, input)
        } else {
            Some(input.clone())
        }
    }
}

impl AggregateFnVTable for NullableSum {
    type Options = NumericalAggregateOpts;
    type Partial = SumV2Partial;

    fn id(&self) -> AggregateFnId {
        static ID: CachedId = CachedId::new("scandal.nullable_sum");
        static CHECKED: CachedId = CachedId::new("scandal.checked_decimal_sum");
        match self {
            Self::Exact => *ID,
            Self::CheckedDecimal => *CHECKED,
        }
    }

    fn serialize(&self, opts: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        SumV2.serialize(opts)
    }

    fn deserialize(&self, bytes: &[u8], session: &VortexSession) -> VortexResult<Self::Options> {
        SumV2.deserialize(bytes, session)
    }

    fn return_dtype(&self, opts: &Self::Options, input: &DType) -> Option<DType> {
        SumV2.return_dtype(opts, &Self::state_input(opts, input)?)
    }

    fn partial_dtype(&self, opts: &Self::Options, input: &DType) -> Option<DType> {
        self.return_dtype(opts, input)
    }

    fn empty_partial(&self, args: Args<'_>) -> VortexResult<Self::Partial> {
        SumV2.empty_partial(args)
    }

    fn partial_from_scalar(&self, args: Args<'_>, scalar: &Scalar) -> VortexResult<Self::Partial> {
        if scalar.is_null() {
            return self.empty_partial(args);
        }
        let dtype = Self::state_input(args.options, args.dtype)
            .and_then(|input| SumV2.partial_dtype(args.options, &input))
            .ok_or_else(|| vortex_err!("invalid SUM input"))?;
        let value = scalar.cast(&args.return_dtype.as_nonnullable())?;
        let state = Scalar::struct_(
            dtype.clone(),
            vec![
                value,
                Scalar::bool(false, NonNullable),
                Scalar::bool(false, NonNullable),
            ],
        );
        SumV2.partial_from_scalar(
            AggregateArgs {
                partial_dtype: &dtype,
                ..args
            },
            &state,
        )
    }

    fn merge_partials(
        &self,
        args: Args<'_>,
        left: Self::Partial,
        right: Self::Partial,
    ) -> VortexResult<Self::Partial> {
        SumV2.merge_partials(args, left, right)
    }

    fn to_scalar(&self, args: Args<'_>, partial: &Self::Partial) -> VortexResult<Scalar> {
        // Saturation means either an overflow or a floating NaN. Only the
        // latter still has a non-null result.
        let sum = SumV2.finalize_scalar(args, partial)?;
        if sum.is_null() && self.is_saturated(args, partial) {
            vortex_bail!("grouped sum overflow");
        }
        Ok(sum)
    }

    fn is_saturated(&self, args: Args<'_>, partial: &Self::Partial) -> bool {
        SumV2.is_saturated(args, partial)
    }

    fn accumulate(
        &self,
        args: Args<'_>,
        partial: &mut Self::Partial,
        batch: &Columnar,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        SumV2.accumulate(args, partial, batch, ctx)
    }

    fn finalize(&self, _: Args<'_>, states: ArrayRef) -> VortexResult<ArrayRef> {
        Ok(states)
    }

    fn finalize_scalar(&self, args: Args<'_>, partial: &Self::Partial) -> VortexResult<Scalar> {
        self.to_scalar(args, partial)
    }
}
