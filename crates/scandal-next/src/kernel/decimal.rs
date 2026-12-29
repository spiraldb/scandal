//! Host-bound decimal arithmetic. Numeric requires equal operand dtypes and
//! infers product precision as 2p+1. A SQL product can have unequal scales
//! and a host-specific precision cap.

use std::fmt;
use vortex_array::arrays::DecimalArray;
use vortex_array::dtype::{BigCast, DType, DecimalDType, DecimalType};
use vortex_array::kernel::SupportsFn;
use vortex_array::scalar::NumericOperator;
use vortex_array::scalar_fn::builtin::numeric::Numeric;
use vortex_array::scalar_fn::{Arity, ChildName, ExecutionArgs, ScalarFnId, ScalarFnVTable};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, match_each_decimal_value_type};
use vortex_buffer::Buffer;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_expr::{Expression, ScalarFnExprExt};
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
    Some(DecimalMath.new_expr(Output(op, result), inputs))
}

fn compatible(op: NumericOperator, l: DecimalDType, r: DecimalDType, out: DecimalDType) -> bool {
    [l, r, out]
        .iter()
        .all(|d| d.precision() <= 39 && d.scale() >= 0)
        && match op {
            NumericOperator::Mul => l.scale().checked_add(r.scale()) == Some(out.scale()),
            NumericOperator::Add | NumericOperator::Sub => {
                l.scale() == out.scale() && r.scale() == out.scale()
            }
            _ => false,
        }
}

#[derive(Clone, Debug)]
pub(crate) struct DecimalMath;

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) struct Output(NumericOperator, DecimalDType);

impl fmt::Display for Output {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.0, self.1)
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
        let op = match out.0 {
            NumericOperator::Add => 0,
            NumericOperator::Sub => 1,
            NumericOperator::Mul => 2,
            _ => vortex_bail!("unsupported decimal operator"),
        };
        Ok(Some(vec![op, out.1.precision(), out.1.scale() as u8]))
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
        Ok(Output(
            op,
            DecimalDType::try_new(precision, scale.try_into()?)?,
        ))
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

    fn is_infallible(&self, _: &Output) -> bool {
        false
    }

    fn return_dtype(&self, out: &Output, args: &[DType]) -> VortexResult<DType> {
        let [DType::Decimal(l, a), DType::Decimal(r, b)] = args else {
            vortex_bail!("expected decimal operands")
        };
        vortex_ensure!(
            compatible(out.0, *l, *r, out.1),
            "unsupported decimal scales"
        );
        Ok(DType::Decimal(out.1, *a | *b))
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
        let validity = left.validity()?.and(right.validity()?)?;
        let mask = validity.execute_mask(args.row_count(), ctx)?;
        // Read narrow inputs in place. Only the arithmetic needs i128.
        let l = Operand::new(&left)?;
        let r = Operand::new(&right)?;
        let values = (0..args.row_count()).map(|i| {
            let (a, b) = (l.at(i), r.at(i));
            let value = match out.0 {
                NumericOperator::Add => a.checked_add(b),
                NumericOperator::Sub => a.checked_sub(b),
                NumericOperator::Mul => a.checked_mul(b),
                _ => unreachable!(),
            };
            value
                .or_else(|| (!mask.value(i)).then_some(0))
                .ok_or_else(|| vortex_err!("decimal overflow"))
        });
        match_each_decimal_value_type!(out.1.canonical_values_type(), |T| {
            let buffer = values
                .enumerate()
                .map(|(i, v)| {
                    <T as BigCast>::from(v?)
                        .or_else(|| (!mask.value(i)).then_some(T::default()))
                        .ok_or_else(|| vortex_err!("decimal overflow"))
                })
                .collect::<VortexResult<Buffer<T>>>()?;
            Ok(DecimalArray::try_new(buffer, out.1, validity, ctx)?.into_array())
        })
    }
}

enum Operand {
    Narrow(Buffer<i64>),
    Wide(Buffer<i128>),
}

impl Operand {
    fn new(array: &DecimalArray) -> VortexResult<Self> {
        match array.values_type() {
            DecimalType::I64 => Ok(Self::Narrow(array.buffer())),
            DecimalType::I128 => Ok(Self::Wide(array.buffer())),
            other => match_each_decimal_value_type!(other, |T| {
                let values = array
                    .buffer::<T>()
                    .iter()
                    .map(|&v| {
                        <i128 as BigCast>::from(v)
                            .ok_or_else(|| vortex_err!("decimal exceeds i128"))
                    })
                    .collect::<VortexResult<_>>()?;
                Ok(Self::Wide(values))
            }),
        }
    }

    fn at(&self, i: usize) -> i128 {
        match self {
            Self::Narrow(values) => values[i] as i128,
            Self::Wide(values) => values[i],
        }
    }
}

/// Arrow checks arithmetic against i128, which can produce 39 digits even
/// when the SQL precision is capped at 38. Keep them until SUM exports its state.
pub fn i128_sum_input(expr: &Expression) -> Expression {
    match expr.as_opt::<DecimalMath>() {
        Some(Output(op, d)) if d.precision() == 38 => DecimalMath.new_expr(
            Output(*op, DecimalDType::new(39, d.scale())),
            expr.children()
                .iter()
                .map(i128_sum_input)
                .collect::<Vec<_>>(),
        ),
        _ => expr.clone(),
    }
}

/// Only exact scale-preserving operations may bypass the host-width array.
pub(super) fn operator(expr: &vortex_array::expr::BoundExpression) -> Option<NumericOperator> {
    let out = *expr.dtype().as_decimal_opt()?;
    let op = expr
        .as_opt::<DecimalMath>()
        .map(|out| out.0)
        .or_else(|| expr.as_opt::<Numeric>().copied())?;
    let l = *expr.child(0).dtype().as_decimal_opt()?;
    let r = *expr.child(1).dtype().as_decimal_opt()?;
    compatible(op, l, r, out).then_some(op)
}
