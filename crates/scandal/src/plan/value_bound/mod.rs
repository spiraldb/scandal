//! [`ValueBound`]: a lower or upper bound on the non-null, non-NaN values of a column.
//!
//! File formats use it to answer the plan-time question "what range can the values of this zone
//! lie in?" from whatever statistics they store (Parquet page/row-group min/max, Vortex zone maps),
//! which may be truncated or otherwise inexact. Over real data it is exactly Vortex's NaN-skipping
//! `Min` (lower) or `Max` (upper), and it delegates to their accumulators.

#[cfg(test)]
mod tests;

use std::fmt::{self, Display, Formatter};

use vortex_array::aggregate_fn::fns::max::{Max, MaxPartial};
use vortex_array::aggregate_fn::fns::min::{Min, MinPartial};
use vortex_array::aggregate_fn::{
    AggregateArgs, AggregateFnId, AggregateFnVTable, NumericalAggregateOpts,
};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, Columnar, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

/// Options for [`ValueBound`]: which side of the values the bound sits on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ValueBoundOptions {
    /// `false` asks for a lower bound, `true` for an upper bound.
    pub upper: bool,
}

impl Display for ValueBoundOptions {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "upper={}", self.upper)
    }
}

/// Host aggregate returning the input dtype made nullable: a value `b` with `b <= v` (lower,
/// `upper=false`) or `b >= v` (upper, `upper=true`) for every non-null, non-NaN value `v` of the
/// input, or null when the input has no such value.
///
/// It is a *bound*, not necessarily an extremum: a format may answer it from truncated or
/// otherwise inexact statistics (e.g. a truncated Parquet string min). Accumulated over actual
/// data it is the exact NaN-skipping min (lower) or max (upper), computed by Vortex's own `Min` /
/// `Max`, so it supports exactly the dtypes they do.
///
/// Floats: bounds exclude NaN. Because `-0.0 == +0.0`, a stored zone min of `±0.0` is only a valid
/// lower bound read as `-0.0`, and a stored max of `±0.0` only a valid upper bound read as `+0.0`;
/// consumers of inexact statistics widen signed zeros accordingly.
///
/// Bind with `ValueBound.bind(ValueBoundOptions { upper: false })`.
#[derive(Clone, Debug)]
pub struct ValueBound;

/// Partial state for [`ValueBound`]: the delegated Vortex `Min` or `Max` partial.
pub enum ValueBoundPartial {
    /// Lower bound, accumulated by Vortex `Min`.
    Lower(MinPartial),
    /// Upper bound, accumulated by Vortex `Max`.
    Upper(MaxPartial),
}

/// The delegated `Min` / `Max` options: bounds never include NaN.
const SKIP_NANS: NumericalAggregateOpts = NumericalAggregateOpts::skip_nans();

/// Re-targets `args` at the delegated `Min` / `Max`, whose return and partial dtypes match ours.
fn inner(args: AggregateArgs<'_, ValueBoundOptions>) -> AggregateArgs<'_, NumericalAggregateOpts> {
    AggregateArgs {
        options: &SKIP_NANS,
        dtype: args.dtype,
        return_dtype: args.return_dtype,
        partial_dtype: args.partial_dtype,
    }
}

impl AggregateFnVTable for ValueBound {
    type Options = ValueBoundOptions;
    type Partial = ValueBoundPartial;

    fn id(&self) -> AggregateFnId {
        static ID: CachedId = CachedId::new("scandal.value_bound");
        *ID
    }

    fn serialize(&self, options: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(Some(vec![u8::from(options.upper)]))
    }

    fn deserialize(
        &self,
        metadata: &[u8],
        _session: &VortexSession,
    ) -> VortexResult<Self::Options> {
        match metadata {
            [0] => Ok(ValueBoundOptions { upper: false }),
            [1] => Ok(ValueBoundOptions { upper: true }),
            _ => vortex_bail!("invalid ValueBound options: expected one boolean byte"),
        }
    }

    fn return_dtype(&self, options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        if options.upper {
            Max.return_dtype(&SKIP_NANS, input_dtype)
        } else {
            Min.return_dtype(&SKIP_NANS, input_dtype)
        }
    }

    fn partial_dtype(&self, options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        if options.upper {
            Max.partial_dtype(&SKIP_NANS, input_dtype)
        } else {
            Min.partial_dtype(&SKIP_NANS, input_dtype)
        }
    }

    fn empty_partial(&self, args: AggregateArgs<'_, Self::Options>) -> VortexResult<Self::Partial> {
        Ok(if args.options.upper {
            ValueBoundPartial::Upper(Max.empty_partial(inner(args))?)
        } else {
            ValueBoundPartial::Lower(Min.empty_partial(inner(args))?)
        })
    }

    fn partial_from_scalar(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        scalar: &Scalar,
    ) -> VortexResult<Self::Partial> {
        Ok(if args.options.upper {
            ValueBoundPartial::Upper(Max.partial_from_scalar(inner(args), scalar)?)
        } else {
            ValueBoundPartial::Lower(Min.partial_from_scalar(inner(args), scalar)?)
        })
    }

    fn merge_partials(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        acc: Self::Partial,
        partial: Self::Partial,
    ) -> VortexResult<Self::Partial> {
        Ok(match (acc, partial) {
            (ValueBoundPartial::Lower(a), ValueBoundPartial::Lower(b)) => {
                ValueBoundPartial::Lower(Min.merge_partials(inner(args), a, b)?)
            }
            (ValueBoundPartial::Upper(a), ValueBoundPartial::Upper(b)) => {
                ValueBoundPartial::Upper(Max.merge_partials(inner(args), a, b)?)
            }
            _ => vortex_bail!("ValueBound cannot merge lower and upper partials"),
        })
    }

    fn to_scalar(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        match partial {
            ValueBoundPartial::Lower(p) => Min.to_scalar(inner(args), p),
            ValueBoundPartial::Upper(p) => Max.to_scalar(inner(args), p),
        }
    }

    fn is_saturated(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> bool {
        match partial {
            ValueBoundPartial::Lower(p) => Min.is_saturated(inner(args), p),
            ValueBoundPartial::Upper(p) => Max.is_saturated(inner(args), p),
        }
    }

    fn try_accumulate(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        partial: &mut Self::Partial,
        batch: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<bool> {
        match partial {
            ValueBoundPartial::Lower(p) => Min.try_accumulate(inner(args), p, batch, ctx),
            ValueBoundPartial::Upper(p) => Max.try_accumulate(inner(args), p, batch, ctx),
        }
    }

    fn accumulate(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        partial: &mut Self::Partial,
        batch: &Columnar,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        match partial {
            ValueBoundPartial::Lower(p) => Min.accumulate(inner(args), p, batch, ctx),
            ValueBoundPartial::Upper(p) => Max.accumulate(inner(args), p, batch, ctx),
        }
    }

    fn finalize(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        partials: ArrayRef,
    ) -> VortexResult<ArrayRef> {
        if args.options.upper {
            Max.finalize(inner(args), partials)
        } else {
            Min.finalize(inner(args), partials)
        }
    }

    fn finalize_scalar(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        self.to_scalar(args, partial)
    }
}
