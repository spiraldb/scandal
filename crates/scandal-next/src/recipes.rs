//! Evaluate guarded expressions in demand order when a vector kernel raises an error.
use scandal::compile::apply_bound_rebound;
use scandal::kernel::project::{Evaluated, execute_with};
use vortex_array::arrays::ConstantArray;
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::expr::BoundExpression as Expr;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::operators::BooleanOperator;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::BufferAllocatorRef;
use vortex_error::VortexResult;
use vortex_functions::case_when::CaseWhen;

pub(crate) fn apply(
    rows: &ArrayRef,
    expr: &Expr,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    apply_with(rows, expr, ctx, &mut Evaluated::new)
}

pub(crate) fn apply_with(
    rows: &ArrayRef,
    expr: &Expr,
    ctx: &mut ExecutionCtx,
    values: &mut dyn FnMut(&ArrayRef, &mut ExecutionCtx) -> VortexResult<Evaluated>,
) -> VortexResult<ArrayRef> {
    let whole = apply_bound_rebound(rows.clone(), expr).and_then(|a| execute_with(a, ctx, values));
    if whole.is_ok() || !(expr.contains::<Boolean>()? || expr.contains::<CaseWhen>()?) {
        return whole;
    }
    let mut out =
        builder_with_capacity_in(expr.dtype(), rows.len(), BufferAllocatorRef::static_ref());
    for i in 0..rows.len() {
        out.append_scalar(&lazy(rows, expr, i, ctx)?)?;
    }
    Ok(out.finish())
}

fn lazy(rows: &ArrayRef, e: &Expr, row: usize, ctx: &mut ExecutionCtx) -> VortexResult<Scalar> {
    let get = |i, ctx: &mut ExecutionCtx| lazy(rows, e.child(i), row, ctx);
    if e.is_root() {
        return rows.execute_scalar(row, ctx);
    }
    if let Some(op) = e.as_opt::<Boolean>() {
        let lhs = get(0, ctx)?;
        let stop = *op == BooleanOperator::Or;
        if lhs.as_bool().value() == Some(stop) {
            return lhs.cast(e.dtype());
        }
        let rhs = get(1, ctx)?;
        return if lhs.is_null() && rhs.as_bool().value() != Some(stop) {
            Ok(Scalar::null(e.dtype().clone()))
        } else {
            rhs.cast(e.dtype())
        };
    }
    if let Some(options) = e.as_opt::<CaseWhen>() {
        for i in 0..options.num_when_then_pairs as usize {
            if get(2 * i, ctx)?.as_bool().value() == Some(true) {
                return get(2 * i + 1, ctx)?.cast(e.dtype());
            }
        }
        if options.has_else {
            return get(e.children().len() - 1, ctx)?.cast(e.dtype());
        }
        return Ok(Scalar::null(e.dtype().clone()));
    }
    let args = (0..e.children().len())
        .map(|i| get(i, ctx).map(Expr::literal))
        .collect::<VortexResult<Vec<_>>>()?;
    apply_bound_rebound(
        ConstantArray::new(Scalar::from(true), 1).into_array(),
        &e.clone().with_children(args)?,
    )?
    .execute_scalar(0, ctx)
}
