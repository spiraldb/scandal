//! Native Vortex wrapping integer arithmetic (`+`, `-`, `*`) matching two's-complement wrapping
//! semantics (e.g. DataFusion `fail_on_overflow = false`) without Arrow↔Vortex roundtrips.

use std::fmt;

use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::{Constant, ConstantArray, Dict, DictArray, PrimitiveArray};
use vortex_array::dtype::{DType, NativePType, Nullability};
use vortex_array::expr::BoundExpression;
use vortex_array::kernel::SupportsFn;
use vortex_array::scalar::{NumericOperator, Scalar};
use vortex_array::scalar_fn::builtin::numeric::Numeric;
use vortex_array::scalar_fn::{Arity, ChildName, ExecutionArgs, ScalarFnId, ScalarFnVTable};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, match_each_integer_ptype};
use vortex_buffer::{BufferAllocatorRef, BufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_expr::{Expression, ScalarFnExprExt, root};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

/// Wrapping integer binary operator matching two's-complement overflow semantics.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum WrappingIntOp {
    Add,
    Sub,
    Mul,
}

impl fmt::Display for WrappingIntOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Add => f.write_str("wrapping_add"),
            Self::Sub => f.write_str("wrapping_sub"),
            Self::Mul => f.write_str("wrapping_mul"),
        }
    }
}

/// Native Vortex `ScalarFnVTable` executing wrapping integer `+`, `-`, `*` directly on Vortex
/// `Constant`, `Dict`, and `PrimitiveArray` slices without host conversion.
#[derive(Clone, Debug)]
pub struct WrappingIntMath;

impl ScalarFnVTable for WrappingIntMath {
    type Options = WrappingIntOp;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.wrapping_int_math");
        *ID
    }

    fn serialize(&self, _options: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(None)
    }

    fn deserialize(
        &self,
        _metadata: &[u8],
        _session: &VortexSession,
    ) -> VortexResult<Self::Options> {
        vortex_bail!("WrappingIntMath is an in-memory host function")
    }

    fn arity(&self, _options: &Self::Options) -> Arity {
        Arity::Exact(2)
    }

    fn child_name(&self, _options: &Self::Options, child_idx: usize) -> ChildName {
        match child_idx {
            0 => ChildName::from("lhs"),
            _ => ChildName::from("rhs"),
        }
    }

    fn is_infallible(&self, _options: &Self::Options) -> bool {
        true
    }

    fn return_dtype(&self, _options: &Self::Options, arg_dtypes: &[DType]) -> VortexResult<DType> {
        vortex_ensure!(
            arg_dtypes.len() == 2,
            "WrappingIntMath requires 2 arguments, got {}",
            arg_dtypes.len()
        );
        match (&arg_dtypes[0], &arg_dtypes[1]) {
            (DType::Primitive(lp, ln), DType::Primitive(rp, rn)) if lp == rp && lp.is_int() => {
                Ok(DType::Primitive(*lp, *ln | *rn))
            }
            (l, r) => {
                vortex_bail!("WrappingIntMath requires matching integer dtypes, got {l}, {r}")
            }
        }
    }

    fn supports(
        &self,
        _supports: SupportsFn<'_>,
        _options: &Self::Options,
        args: &[DType],
    ) -> bool {
        matches!(
            args,
            [DType::Primitive(lp, _), DType::Primitive(rp, _)] if lp == rp && lp.is_int()
        )
    }

    fn execute(
        &self,
        options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let len = args.row_count();
        let lhs = args.get(0)?;
        let rhs = args.get(1)?;
        execute_wrapping(*options, lhs, rhs, len, ctx)
    }
}

fn execute_wrapping(
    op: WrappingIntOp,
    lhs: ArrayRef,
    rhs: ArrayRef,
    len: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let (ptype, out_null) = match (lhs.dtype(), rhs.dtype()) {
        (DType::Primitive(lp, ln), DType::Primitive(rp, rn)) if lp == rp && lp.is_int() => {
            (*lp, *ln | *rn)
        }
        (l, r) => vortex_bail!("WrappingIntMath requires matching integer dtypes, got {l}, {r}"),
    };
    let out_dtype = DType::Primitive(ptype, out_null);

    let lhs_const = lhs.as_opt::<Constant>();
    let rhs_const = rhs.as_opt::<Constant>();

    if lhs_const.is_some_and(|c| c.scalar().is_null())
        || rhs_const.is_some_and(|c| c.scalar().is_null())
    {
        return Ok(ConstantArray::new(Scalar::null(out_dtype), len).into_array());
    }

    if let (Some(lc), Some(rc)) = (lhs_const, rhs_const) {
        let scalar = match_each_integer_ptype!(ptype, |T| {
            let lv = lc
                .scalar()
                .as_primitive()
                .typed_value::<T>()
                .ok_or_else(|| vortex_err!("expected non-null integer scalar"))?;
            let rv = rc
                .scalar()
                .as_primitive()
                .typed_value::<T>()
                .ok_or_else(|| vortex_err!("expected non-null integer scalar"))?;
            Scalar::primitive(apply_op(op, lv, rv), out_null)
        });
        return Ok(ConstantArray::new(scalar, len).into_array());
    }

    // Preserve dictionary encoding when combining a DictArray with a Constant scalar:
    // wrapping integer math is infallible, so applying it directly to `dict.values()` is
    // exact even if some dictionary values are unreferenced.
    if let (Some(dict), Some(rc)) = (lhs.as_opt::<Dict>(), rhs_const) {
        let values = dict.values().clone();
        let rc_for_vals = ConstantArray::new(rc.scalar().clone(), values.len()).into_array();
        let new_values = execute_wrapping(op, values, rc_for_vals, dict.values().len(), ctx)?;
        return Ok(DictArray::try_new(dict.codes().clone(), new_values)?.into_array());
    }
    if let (Some(lc), Some(dict)) = (lhs_const, rhs.as_opt::<Dict>()) {
        let values = dict.values().clone();
        let lc_for_vals = ConstantArray::new(lc.scalar().clone(), values.len()).into_array();
        let new_values = execute_wrapping(op, lc_for_vals, values, dict.values().len(), ctx)?;
        return Ok(DictArray::try_new(dict.codes().clone(), new_values)?.into_array());
    }

    if let Some(rc) = rhs_const {
        let lp = lhs.execute::<PrimitiveArray>(ctx)?;
        let validity = normalize_validity(lp.validity()?, out_null);
        let out = match_each_integer_ptype!(ptype, |T| {
            let rv = rc
                .scalar()
                .as_primitive()
                .typed_value::<T>()
                .ok_or_else(|| vortex_err!("expected non-null integer scalar"))?;
            apply_array_scalar(op, lp.as_slice::<T>(), rv, validity, ctx.allocator())
        });
        return Ok(out);
    }

    if let Some(lc) = lhs_const {
        let rp = rhs.execute::<PrimitiveArray>(ctx)?;
        let validity = normalize_validity(rp.validity()?, out_null);
        let out = match_each_integer_ptype!(ptype, |T| {
            let lv = lc
                .scalar()
                .as_primitive()
                .typed_value::<T>()
                .ok_or_else(|| vortex_err!("expected non-null integer scalar"))?;
            apply_scalar_array(op, lv, rp.as_slice::<T>(), validity, ctx.allocator())
        });
        return Ok(out);
    }

    let lp = lhs.execute::<PrimitiveArray>(ctx)?;
    let rp = rhs.execute::<PrimitiveArray>(ctx)?;
    let validity = normalize_validity(lp.validity()?.and(rp.validity()?)?, out_null);
    let out = match_each_integer_ptype!(ptype, |T| {
        apply_array_array(
            op,
            lp.as_slice::<T>(),
            rp.as_slice::<T>(),
            validity,
            ctx.allocator(),
        )
    });
    Ok(out)
}

#[inline]
fn normalize_validity(validity: Validity, nullability: Nullability) -> Validity {
    if nullability.is_nullable() && matches!(validity, Validity::NonNullable) {
        Validity::AllValid
    } else {
        validity
    }
}

trait WrappingInt: NativePType {
    fn w_add(self, rhs: Self) -> Self;
    fn w_sub(self, rhs: Self) -> Self;
    fn w_mul(self, rhs: Self) -> Self;
}

macro_rules! impl_wrapping_int {
    ($($t:ty),+ $(,)?) => {
        $(
            impl WrappingInt for $t {
                #[inline]
                fn w_add(self, rhs: Self) -> Self {
                    self.wrapping_add(rhs)
                }
                #[inline]
                fn w_sub(self, rhs: Self) -> Self {
                    self.wrapping_sub(rhs)
                }
                #[inline]
                fn w_mul(self, rhs: Self) -> Self {
                    self.wrapping_mul(rhs)
                }
            }
        )+
    };
}

impl_wrapping_int!(i8, i16, i32, i64, u8, u16, u32, u64);

#[inline]
fn apply_op<T: WrappingInt>(op: WrappingIntOp, lhs: T, rhs: T) -> T {
    match op {
        WrappingIntOp::Add => lhs.w_add(rhs),
        WrappingIntOp::Sub => lhs.w_sub(rhs),
        WrappingIntOp::Mul => lhs.w_mul(rhs),
    }
}

fn apply_array_scalar<T: WrappingInt>(
    op: WrappingIntOp,
    lhs: &[T],
    rhs: T,
    validity: Validity,
    allocator: &BufferAllocatorRef,
) -> ArrayRef {
    let mut buf = BufferMut::<T>::with_capacity_in(lhs.len(), allocator.clone());
    match op {
        WrappingIntOp::Add => buf.extend(lhs.iter().map(|&v| v.w_add(rhs))),
        WrappingIntOp::Sub => buf.extend(lhs.iter().map(|&v| v.w_sub(rhs))),
        WrappingIntOp::Mul => buf.extend(lhs.iter().map(|&v| v.w_mul(rhs))),
    }
    PrimitiveArray::new(buf.freeze(), validity).into_array()
}

fn apply_scalar_array<T: WrappingInt>(
    op: WrappingIntOp,
    lhs: T,
    rhs: &[T],
    validity: Validity,
    allocator: &BufferAllocatorRef,
) -> ArrayRef {
    let mut buf = BufferMut::<T>::with_capacity_in(rhs.len(), allocator.clone());
    match op {
        WrappingIntOp::Add => buf.extend(rhs.iter().map(|&v| lhs.w_add(v))),
        WrappingIntOp::Sub => buf.extend(rhs.iter().map(|&v| lhs.w_sub(v))),
        WrappingIntOp::Mul => buf.extend(rhs.iter().map(|&v| lhs.w_mul(v))),
    }
    PrimitiveArray::new(buf.freeze(), validity).into_array()
}

fn apply_array_array<T: WrappingInt>(
    op: WrappingIntOp,
    lhs: &[T],
    rhs: &[T],
    validity: Validity,
    allocator: &BufferAllocatorRef,
) -> ArrayRef {
    let mut buf = BufferMut::<T>::with_capacity_in(lhs.len(), allocator.clone());
    match op {
        WrappingIntOp::Add => buf.extend(lhs.iter().zip(rhs).map(|(&a, &b)| a.w_add(b))),
        WrappingIntOp::Sub => buf.extend(lhs.iter().zip(rhs).map(|(&a, &b)| a.w_sub(b))),
        WrappingIntOp::Mul => buf.extend(lhs.iter().zip(rhs).map(|(&a, &b)| a.w_mul(b))),
    }
    PrimitiveArray::new(buf.freeze(), validity).into_array()
}

/// Rewrites every integer `Binary(Add | Sub | Mul)` node in `expr` (verified via binding against
/// `schema_dtype`) into native [`WrappingIntMath`], leaving floating-point, decimal, and
/// comparison operators untouched.
#[must_use]
pub fn rewrite_wrapping_int_math(expr: Expression, schema_dtype: &DType) -> Option<Expression> {
    let bound = expr.bind(schema_dtype).ok()?;
    rewrite_bound(&bound).ok()
}

fn rewrite_bound(node: &BoundExpression) -> VortexResult<Expression> {
    if node.is_root() {
        return Ok(root());
    }
    let children = node
        .children()
        .iter()
        .map(rewrite_bound)
        .collect::<VortexResult<Vec<_>>>()?;
    if let Some(op) = node.as_opt::<Numeric>()
        && matches!(node.dtype(), DType::Primitive(p, _) if p.is_int())
    {
        let wrap_op = match op {
            NumericOperator::Add => Some(WrappingIntOp::Add),
            NumericOperator::Sub => Some(WrappingIntOp::Sub),
            NumericOperator::Mul => Some(WrappingIntOp::Mul),
            _ => None,
        };
        if let Some(wrap_op) = wrap_op {
            return Ok(WrappingIntMath.new_expr(wrap_op, children));
        }
    }
    let scalar_fn = node
        .as_scalar()
        .ok_or_else(|| vortex_err!("expected scalar_fn on non-root bound expression"))?;
    Expression::try_new(scalar_fn.clone(), children)
}
