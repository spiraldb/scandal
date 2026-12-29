//! Integer reduction with a host-selected arithmetic contract. A wide sum over
//! at most u64::MAX signed inputs of up to 64 bits fits in i128, in any order.
//! The physical loop may still use 64-bit lanes for an individual batch.

#[cfg(test)]
mod tests;

use std::fmt;
use std::sync::LazyLock;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::aggregate_fn::session::AggregateFnSessionExt;
use vortex_array::aggregate_fn::{AggregateFnRef, AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::arrays::Constant;

use crate::kernel::integer::reduce;
use vortex_array::aggregate_fn::{AggregateArgs, AggregateFnId, AggregateFnVTable};
use vortex_array::dtype::{DType, DecimalDType, Nullability::Nullable, PType};
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_array::stats::{Precision, Stat, StatsProvider, StatsProviderExt};
use vortex_array::{ArrayRef, Canonical, Columnar, ExecutionCtx, match_each_integer_ptype};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

use vortex_array::scalar_fn::builtin::cast::Cast;
use vortex_functions::list_length::ListLength;

use super::{AggRequest, BoundFieldExt, FieldOrdinal};

impl AggRequest {
    /// Physical list field for a scalar integer sum of list lengths.
    #[must_use]
    pub(super) fn list_length_sum_field(&self, physical: &DType) -> Option<FieldOrdinal> {
        if !self.func().is::<IntegerSum>() {
            return None;
        }
        let input = self.input()?;
        let length = match input.dtype() {
            DType::Primitive(PType::I64, _) if input.is::<Cast>() => input.child(0),
            DType::Primitive(PType::U64, _) => input,
            _ => return None,
        };
        length.as_opt::<ListLength>()?;
        let list = length.child(0);
        if list.dtype().is_nullable() && !input.dtype().is_nullable() {
            return None;
        }
        list.physical_field(physical)
    }

    /// Answer an integer sum of list lengths given exact counts of non-null
    /// lists and element positions (including null elements) for a field.
    /// A total fitting i64 also proves every individual length cast is safe.
    pub fn try_list_length_sum(
        &self,
        physical: &DType,
        counts: impl FnOnce(FieldOrdinal) -> Option<(u64, u64)>,
    ) -> Option<Scalar> {
        let field = self.list_length_sum_field(physical)?;
        let input = self.input()?;
        let (lists, elements) = counts(field)?;
        if lists == 0 {
            return Some(Scalar::null(self.partial_dtype()?));
        }
        let sum = if input.dtype().is_signed_int() {
            Scalar::primitive(i64::try_from(elements).ok()?, Nullable)
        } else {
            Scalar::primitive(elements, Nullable)
        };
        self.partial_from_stored_sum(&sum, true)
    }
}

/// SQL SUM whose result also represents its mergeable partial. NULL indicates
/// no non-null inputs. A zero sum always has a value, even after wrapping.
#[derive(Clone, Debug)]
pub struct IntegerSum;

impl IntegerSum {
    /// Recover a wide result, including from a deserialized decimal array.
    pub fn wide_value(scalar: &Scalar) -> VortexResult<Option<i128>> {
        vortex_ensure!(
            scalar.dtype().as_decimal_opt() == Some(&DecimalDType::new(39, 0)),
            "expected wide integer sum, got {}",
            scalar.dtype()
        );
        scalar
            .as_decimal()
            .decimal_value()
            .map(|value| {
                value
                    .cast::<i128>()
                    .ok_or_else(|| vortex_err!("wide sum out of range"))
            })
            .transpose()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum SumWidth {
    /// Modulo 2^64, preserving the input signedness.
    Wrapping,
    /// Signed 128-bit accumulator with a lossless scale-zero decimal carrier.
    Wide,
}

impl fmt::Display for SumWidth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl SumWidth {
    fn value(value: &Scalar) -> Option<i128> {
        let p = value.as_primitive_opt()?;
        if p.ptype().is_signed_int() {
            p.as_::<i64>().map(i128::from)
        } else if p.ptype().is_unsigned_int() {
            p.as_::<u64>().map(i128::from)
        } else {
            None
        }
    }

    /// A nonzero stored sum proves that a nullable input has values. A
    /// legacy zero requires a separate witness to distinguish NULL from 0.
    pub(super) fn stored(sum: &Scalar, has_values: bool) -> Option<i128> {
        Self::value(sum).filter(|&value| value != 0 || has_values)
    }

    fn result(dtype: &DType, value: i128) -> Scalar {
        match dtype {
            DType::Decimal(decimal, _) => {
                Scalar::decimal(DecimalValue::I128(value), *decimal, Nullable)
            }
            DType::Primitive(PType::I64, _) => Scalar::primitive(value as i64, Nullable),
            _ => Scalar::primitive(value as u64, Nullable),
        }
    }

    pub(super) fn repeated(self, value: &Scalar, non_null_count: u64) -> Option<Scalar> {
        let dtype = IntegerSum.return_dtype(&self, value.dtype())?;
        let product = Self::value(value)?.wrapping_mul(i128::from(non_null_count));
        Some(Self::result(&dtype, product))
    }

    /// Every subset and prefix must fit, including the most negative one.
    /// Decimal bounds and sums are in unscaled units. Never fetch statistics.
    pub(crate) fn narrow(self, input: &ArrayRef) -> bool {
        let rows = input.len() as u64;
        if self == Self::Wrapping || rows == 0 {
            return true;
        }
        let limit = i128::from(i64::MAX) / i128::from(rows);
        match input.dtype() {
            DType::Primitive(p, _) if AggRequest::integer_sum_fits(*p, rows) => return true,
            DType::Decimal(d, _)
                if d.precision() <= 18 && 10i128.pow(u32::from(d.precision())) - 1 <= limit =>
            {
                return true;
            }
            _ => {}
        }
        let stats = input.statistics();
        let bound = |stat| {
            let Precision::Exact(x) = stats.get(stat) else {
                return None;
            };
            if let Some(decimal) = x.as_decimal_opt() {
                decimal.decimal_value()?.cast::<i128>()
            } else {
                Self::value(&x)
            }
        };
        matches!((bound(Stat::Min), bound(Stat::Max)), (Some(lo), Some(hi))
            if lo <= hi && lo >= i128::from(i64::MIN) / i128::from(rows) && hi <= limit)
    }
}

impl AggregateFnVTable for IntegerSum {
    type Options = SumWidth;
    type Partial = Option<i128>;

    fn id(&self) -> AggregateFnId {
        static ID: CachedId = CachedId::new("scandal.integer_sum");
        *ID
    }

    fn serialize(&self, width: &SumWidth) -> VortexResult<Option<Vec<u8>>> {
        Ok(Some(vec![match width {
            SumWidth::Wrapping => 0,
            SumWidth::Wide => 1,
        }]))
    }

    fn deserialize(&self, metadata: &[u8], _: &VortexSession) -> VortexResult<SumWidth> {
        match metadata {
            [0] => Ok(SumWidth::Wrapping),
            [1] => Ok(SumWidth::Wide),
            _ => vortex_bail!("invalid integer sum width"),
        }
    }

    fn return_dtype(&self, width: &SumWidth, input: &DType) -> Option<DType> {
        match width {
            SumWidth::Wide if input.is_signed_int() => {
                Some(DType::Decimal(DecimalDType::new(39, 0), Nullable))
            }
            SumWidth::Wrapping if input.is_signed_int() => {
                Some(DType::Primitive(PType::I64, Nullable))
            }
            SumWidth::Wrapping if input.is_unsigned_int() => {
                Some(DType::Primitive(PType::U64, Nullable))
            }
            _ => None,
        }
    }

    fn partial_dtype(&self, width: &SumWidth, input: &DType) -> Option<DType> {
        self.return_dtype(width, input)
    }

    fn empty_partial(&self, _: AggregateArgs<'_, SumWidth>) -> VortexResult<Self::Partial> {
        Ok(None)
    }

    fn partial_from_scalar(
        &self,
        args: AggregateArgs<'_, SumWidth>,
        scalar: &Scalar,
    ) -> VortexResult<Self::Partial> {
        vortex_ensure!(
            scalar.dtype().eq_ignore_nullability(args.partial_dtype),
            "invalid integer sum partial dtype {}",
            scalar.dtype()
        );
        if scalar.is_null() {
            return Ok(None);
        }
        let value = match args.options {
            SumWidth::Wrapping => SumWidth::value(scalar),
            SumWidth::Wide => return Self::wide_value(scalar),
        };
        Ok(Some(value.ok_or_else(|| {
            vortex_err!("integer sum partial out of range")
        })?))
    }

    fn merge_partials(
        &self,
        args: AggregateArgs<'_, SumWidth>,
        first: Self::Partial,
        second: Self::Partial,
    ) -> VortexResult<Self::Partial> {
        match (first, second) {
            (Some(a), Some(b)) => Ok(Some(match args.options {
                SumWidth::Wide => a
                    .checked_add(b)
                    .ok_or_else(|| vortex_err!("integer sum overflow"))?,
                SumWidth::Wrapping => a.wrapping_add(b),
            })),
            (a, b) => Ok(a.or(b)),
        }
    }

    fn to_scalar(
        &self,
        args: AggregateArgs<'_, SumWidth>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        Ok(match partial {
            Some(value) => SumWidth::result(args.partial_dtype, *value),
            None => Scalar::null(args.partial_dtype.clone()),
        })
    }

    fn is_saturated(&self, _: AggregateArgs<'_, SumWidth>, _: &Self::Partial) -> bool {
        false
    }

    fn try_accumulate(
        &self,
        args: AggregateArgs<'_, SumWidth>,
        partial: &mut Self::Partial,
        batch: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<bool> {
        if batch.is_empty() {
            return Ok(true);
        }
        let stats = batch.statistics();
        if let Precision::Exact(sum) = stats.get(Stat::Sum)
            && let Some(value) = SumWidth::stored(
                &sum,
                !batch.dtype().is_nullable()
                    || matches!(stats.get_as::<u64>(Stat::NullCount), Precision::Exact(n) if n < batch.len() as u64),
            )
        {
            *partial = self.merge_partials(args, *partial, Some(value))?;
            return Ok(true);
        }
        if batch.is_canonical() || batch.is::<Constant>() {
            return Ok(false);
        }
        // Reuse registered reductions (e.g. run ends and sparse patches)
        // without asking a checked accumulator to decode or finalize. On
        // overflow only this batch needs the host-specific arithmetic.
        static SUM: LazyLock<AggregateFnRef> =
            LazyLock::new(|| SumV2.bind(NumericalAggregateOpts::default()));
        let kernel = ctx
            .session()
            .aggregate_fns()
            .find_aggregate_kernel(batch.encoding_id(), SUM.id());
        let Some(kernel) = kernel else {
            return Ok(false);
        };
        let Some(result) = kernel.aggregate(&SUM, batch, ctx)? else {
            return Ok(false);
        };
        let Some(state) = result.as_struct_opt() else {
            return Ok(false);
        };
        let flag = |name: &str| bool::try_from(&state.field(name)?).ok();
        if flag("is_overflow") != Some(false) {
            return Ok(false);
        }
        match flag("is_empty") {
            Some(true) => Ok(true),
            Some(false) => {
                let Some(value) = state.field("sum").as_ref().and_then(SumWidth::value) else {
                    return Ok(false);
                };
                *partial = self.merge_partials(args, *partial, Some(value))?;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    fn accumulate(
        &self,
        args: AggregateArgs<'_, SumWidth>,
        partial: &mut Self::Partial,
        batch: &Columnar,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let next = match batch {
            Columnar::Constant(c) => {
                SumWidth::value(c.scalar()).map(|v| v.wrapping_mul(batch.len() as i128))
            }
            Columnar::Canonical(Canonical::Primitive(p)) => {
                let valid = p.as_ref().validity()?.execute_mask(batch.len(), ctx)?;
                let narrow = args.options.narrow(p.as_ref());
                match_each_integer_ptype!(p.ptype(), |T| {
                    let values = p.as_slice::<T>();
                    if narrow {
                        reduce(values, &valid, |x| i128::from(x) as i64, i64::wrapping_add)
                            .map(i128::from)
                    } else {
                        reduce(values, &valid, i128::from, i128::wrapping_add)
                    }
                })
            }
            _ => vortex_bail!("integer sum requires integer input"),
        };
        *partial = self.merge_partials(args, *partial, next)?;
        Ok(())
    }

    fn finalize(&self, _: AggregateArgs<'_, SumWidth>, states: ArrayRef) -> VortexResult<ArrayRef> {
        Ok(states)
    }

    fn finalize_scalar(
        &self,
        args: AggregateArgs<'_, SumWidth>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        self.to_scalar(args, partial)
    }
}
