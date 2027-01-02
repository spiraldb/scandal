//! Evaluate guarded expressions in demand order when a vector kernel raises an error.
use crate::expr::is_infallible_expr;
use crate::fields::{apply_bound_rebound, rebind_bound_expr};
use crate::kernel::project::{Evaluated, EvaluationError, Values, execute_with};
use crate::scan::Batch;
use vortex_array::arrays::{ConstantArray, ScalarFnArray};
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::expr::BoundExpression as Expr;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::boolean::Boolean;
use vortex_array::scalar_fn::builtin::operators::BooleanOperator;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::ArrayExprExt;
use vortex_functions::case_when::CaseWhen;

/// The values an expression reads. Positions are only built for an expression that names them.
struct Input<'a> {
    rows: &'a ArrayRef,
    positions: Option<ArrayRef>,
}

pub(crate) fn apply(
    rows: &ArrayRef,
    expr: &Expr,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    Input {
        rows,
        positions: None,
    }
    .evaluate(expr, ctx, &mut Evaluated::new)
}

impl Batch {
    pub(crate) fn apply(&self, expr: &Expr, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        self.apply_with(expr, ctx, &mut Evaluated::new)
    }

    pub(crate) fn apply_with<E: EvaluationError>(
        &self,
        expr: &Expr,
        ctx: &mut ExecutionCtx,
        values: &mut Values<'_, E>,
    ) -> Result<ArrayRef, E> {
        Input {
            rows: &self.array,
            positions: names_position(expr).then(|| self.position_array(ctx.allocator())),
        }
        .evaluate(expr, ctx, values)
    }
}

/// Whether AND, OR or CASE may keep this expression from an error on some rows. It then has to be
/// evaluated here: left as a lazy array, the error would surface where nothing knows the guard.
pub(crate) fn is_guarded(expr: &Expr) -> VortexResult<bool> {
    Ok((expr.contains::<Boolean>()? || expr.contains::<CaseWhen>()?) && !is_infallible_expr(expr))
}

fn is_position(expr: &Expr) -> bool {
    expr.as_scalar()
        .is_some_and(|f| f.id().as_ref() == "vortex.row_idx")
}

fn names_position(expr: &Expr) -> bool {
    is_position(expr) || expr.children().iter().any(names_position)
}

impl Input<'_> {
    fn evaluate<E: EvaluationError>(
        &self,
        expr: &Expr,
        ctx: &mut ExecutionCtx,
        values: &mut Values<'_, E>,
    ) -> Result<ArrayRef, E> {
        let whole = self
            .bind(expr)
            .map_err(E::from)
            .and_then(|a| execute_with(a, ctx, values));
        // A parked evaluation has no expression error to retry row by row.
        if !matches!(&whole, Err(error) if !error.parked()) || !is_guarded(expr)? {
            return whole;
        }
        let mut out = builder_with_capacity_in(expr.dtype(), self.rows.len(), ctx.allocator());
        for i in 0..self.rows.len() {
            out.append_scalar(&self.lazy(expr, i, ctx)?)?;
        }
        Ok(out.finish())
    }

    fn bind(&self, expr: &Expr) -> VortexResult<ArrayRef> {
        let Some(positions) = &self.positions else {
            return apply_bound_rebound(self.rows.clone(), expr);
        };
        self.with_positions(&*rebind_bound_expr(expr, self.rows.dtype())?, positions)
    }

    fn with_positions(&self, expr: &Expr, positions: &ArrayRef) -> VortexResult<ArrayRef> {
        if is_position(expr) {
            return Ok(positions.clone());
        }
        match expr.as_scalar() {
            Some(f) if names_position(expr) => {
                let children = expr.children().iter();
                let children = children
                    .map(|child| self.with_positions(child, positions))
                    .collect::<VortexResult<Vec<_>>>()?;
                Ok(ScalarFnArray::try_new(f.clone(), children)?.into_array())
            }
            _ => self.rows.clone().apply_bound(expr),
        }
    }

    fn lazy(&self, e: &Expr, row: usize, ctx: &mut ExecutionCtx) -> VortexResult<Scalar> {
        let get = |i, ctx: &mut ExecutionCtx| self.lazy(e.child(i), row, ctx);
        if e.is_root() {
            return self.rows.execute_scalar(row, ctx);
        }
        if let Some(positions) = self.positions.as_ref().filter(|_| is_position(e)) {
            return positions.execute_scalar(row, ctx);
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
}
