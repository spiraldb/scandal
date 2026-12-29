//! Host-bound decimal arithmetic. Numeric requires equal operand dtypes and
//! infers product precision as 2p+1. A SQL product can have unequal scales
//! and a host-specific precision cap.

use num_traits::{CheckedAdd, CheckedMul, CheckedSub};
use std::fmt;
use vortex_array::arrays::DecimalArray;
use vortex_array::dtype::{BigCast, DType, DecimalDType, DecimalType, NativeDecimalType, i256};
use vortex_array::kernel::SupportsFn;
use vortex_array::scalar::NumericOperator;
use vortex_array::scalar_fn::builtin::numeric::Numeric;
use vortex_array::scalar_fn::{
    Arity, ChildName, ExecutionArgs, ReduceNode, ReduceNodeValidity, ScalarFnId, ScalarFnVTable,
};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, match_each_decimal_value_type};
use vortex_buffer::{Buffer, BufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_expr::{Expression, ScalarFnExprExt};
use vortex_mask::Mask;
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

/// Use the host's already coerced argument and result types. Decline any
/// operation requiring rounding.
pub fn arithmetic(
    op: NumericOperator,
    left: DecimalDType,
    right: DecimalDType,
    result: DecimalDType,
    inputs: [Expression; 2],
) -> Option<Expression> {
    if !compatible(op, left, right, result) {
        return None;
    }
    let precision = match op {
        NumericOperator::Mul => 2 * left.precision() + 1,
        _ => left.precision() + 1,
    };
    if left == right && result.precision() == precision {
        return Some(Numeric.new_expr(op, inputs));
    }
    Some(DecimalMath.new_expr(
        Output {
            op,
            dtype: result,
            checked_i128: false,
        },
        inputs,
    ))
}

fn compatible(op: NumericOperator, l: DecimalDType, r: DecimalDType, out: DecimalDType) -> bool {
    [l, r, out].iter().all(|d| d.scale() >= 0)
        && match op {
            NumericOperator::Mul => l.scale().checked_add(r.scale()) == Some(out.scale()),
            NumericOperator::Add | NumericOperator::Sub => {
                l.scale() == out.scale() && r.scale() == out.scale()
            }
            _ => false,
        }
}

/// Arithmetic with a result type chosen by the host.
#[derive(Clone, Debug)]
pub struct DecimalMath;

/// Scale-preserving operation and its result precision and scale.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct Output {
    pub op: NumericOperator,
    pub dtype: DecimalDType,
    checked_i128: bool,
}

impl Output {
    /// An i128 intermediate may need 39 digits, but excludes the rest of that decimal range.
    pub fn checked_i128(op: NumericOperator, scale: i8) -> Self {
        Self {
            op,
            dtype: DecimalDType::new(39, scale),
            checked_i128: true,
        }
    }
}

impl fmt::Display for Output {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.op, self.dtype)
    }
}

#[cfg(test)]
thread_local! { pub(crate) static WIDE_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

impl ScalarFnVTable for DecimalMath {
    type Options = Output;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.decimal_math");
        *ID
    }

    fn serialize(&self, out: &Output) -> VortexResult<Option<Vec<u8>>> {
        let op = match out.op {
            NumericOperator::Add => 0,
            NumericOperator::Sub => 1,
            NumericOperator::Mul => 2,
            _ => vortex_bail!("unsupported decimal operator"),
        };
        // Zero denotes signed i128. Decimal precisions start at one.
        let precision = if out.checked_i128 {
            0
        } else {
            out.dtype.precision()
        };
        Ok(Some(vec![op, precision, out.dtype.scale() as u8]))
    }

    fn deserialize(&self, bytes: &[u8], _: &VortexSession) -> VortexResult<Output> {
        let &[op, precision, scale] = bytes else {
            vortex_bail!("invalid decimal arithmetic")
        };
        let op = match op {
            0 => NumericOperator::Add,
            1 => NumericOperator::Sub,
            2 => NumericOperator::Mul,
            _ => vortex_bail!("unsupported decimal operator"),
        };
        let checked_i128 = precision == 0;
        let dtype =
            DecimalDType::try_new(if checked_i128 { 39 } else { precision }, scale.try_into()?)?;
        Ok(Output {
            op,
            dtype,
            checked_i128,
        })
    }

    fn arity(&self, _: &Output) -> Arity {
        Arity::Exact(2)
    }

    fn child_name(&self, _: &Output, i: usize) -> ChildName {
        ChildName::from(if i == 0 { "lhs" } else { "rhs" })
    }

    fn is_strict(&self, _: &Output) -> bool {
        true
    }

    // Even a validity-only consumer must observe arithmetic overflow.
    fn validity<T: ReduceNode>(&self, _: &Output, _: &T) -> VortexResult<ReduceNodeValidity<T>> {
        Ok(ReduceNodeValidity::Irreducible)
    }

    fn return_dtype(&self, out: &Output, args: &[DType]) -> VortexResult<DType> {
        let [DType::Decimal(l, a), DType::Decimal(r, b)] = args else {
            vortex_bail!("expected decimal operands")
        };
        vortex_ensure!(
            compatible(out.op, *l, *r, out.dtype),
            "unsupported decimal scales"
        );
        Ok(DType::Decimal(out.dtype, *a | *b))
    }

    fn supports(&self, _: SupportsFn<'_>, out: &Output, args: &[DType]) -> bool {
        self.return_dtype(out, args).is_ok()
    }

    fn execute(
        &self,
        out: &Output,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        #[cfg(test)]
        WIDE_CALLS.set(WIDE_CALLS.get() + 1);
        let left = args.get(0)?.execute::<DecimalArray>(ctx)?;
        let right = args.get(1)?.execute::<DecimalArray>(ctx)?;
        let widths = [
            left.values_type(),
            right.values_type(),
            out.dtype.canonical_values_type(),
        ];
        if !out.checked_i128 && widths.contains(&DecimalType::I256) {
            out.evaluate::<i256>(&left, &right, ctx)
        } else {
            out.evaluate::<i128>(&left, &right, ctx)
        }
    }
}

impl Output {
    fn evaluate<W>(
        &self,
        left: &DecimalArray,
        right: &DecimalArray,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef>
    where
        W: NativeDecimalType + From<i64> + CheckedAdd + CheckedSub + CheckedMul,
    {
        let validity = left.validity()?.and(right.validity()?)?;
        let mask = validity.execute_mask(left.len(), ctx)?;
        let l = Operand::<W>::new(left, &mask)?;
        let r = Operand::<W>::new(right, &mask)?;
        match_each_decimal_value_type!(self.dtype.canonical_values_type(), |T| {
            let mut values = BufferMut::<T>::with_capacity(left.len());
            for i in 0..left.len() {
                let (a, b) = (l.at(i), r.at(i));
                let value = match self.op {
                    NumericOperator::Add => a.checked_add(&b),
                    NumericOperator::Sub => a.checked_sub(&b),
                    NumericOperator::Mul => a.checked_mul(&b),
                    _ => unreachable!(),
                }
                .and_then(<T as BigCast>::from)
                .or_else(|| (!mask.value(i)).then_some(T::default()))
                .ok_or_else(|| vortex_err!("decimal overflow"))?;
                values.push(value);
            }
            Ok(DecimalArray::try_new(values.freeze(), self.dtype, validity, ctx)?.into_array())
        })
    }
}

// Read the common i64 coefficients in place even when the result is wider.
enum Operand<W> {
    Narrow(Buffer<i64>),
    Wide(Buffer<W>),
}

impl<W: NativeDecimalType + From<i64>> Operand<W> {
    fn new(array: &DecimalArray, valid: &Mask) -> VortexResult<Self> {
        match array.values_type() {
            DecimalType::I64 => Ok(Self::Narrow(array.buffer())),
            width if width == W::DECIMAL_TYPE => Ok(Self::Wide(array.buffer())),
            other => match_each_decimal_value_type!(other, |T| {
                let values = array
                    .buffer::<T>()
                    .iter()
                    .enumerate()
                    .map(|(i, &v)| {
                        <W as BigCast>::from(v)
                            .or_else(|| (!valid.value(i)).then_some(W::default()))
                    })
                    .collect::<Option<_>>()
                    .ok_or_else(|| vortex_err!("decimal overflow"))?;
                Ok(Self::Wide(values))
            }),
        }
    }

    fn at(&self, i: usize) -> W {
        match self {
            Self::Narrow(values) => values[i].into(),
            Self::Wide(values) => values[i],
        }
    }
}

/// Only exact scale-preserving operations may bypass the host-width array.
pub(super) fn operator(expr: &vortex_array::expr::BoundExpression) -> Option<NumericOperator> {
    let out = *expr.dtype().as_decimal_opt()?;
    let op = expr
        .as_opt::<DecimalMath>()
        .map(|out| out.op)
        .or_else(|| expr.as_opt::<Numeric>().copied())?;
    let l = *expr.child(0).dtype().as_decimal_opt()?;
    let r = *expr.child(1).dtype().as_decimal_opt()?;
    compatible(op, l, r, out).then_some(op)
}
