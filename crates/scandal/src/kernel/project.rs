//! Evaluate a projected array for either scan engine, preserving encoded children.

use vortex_array::arrays::scalar_fn::{AnyScalarFn, ScalarFnArrayExt};
use vortex_array::arrays::{Dict, ListView, RunEnd, ScalarFn, ScalarFnArray, List, Struct, FixedSizeList};
use vortex_array::{ArrayEq, EqMode};
use vortex_array::matcher::Matcher;
use vortex_array::expr::BoundExpression;
use vortex_expr::ArrayExprExt;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_functions::list_transform::ListTransform;

pub(crate) fn contains_scalar_fn(arr: &ArrayRef) -> bool {
    if arr.is::<AnyScalarFn>() {
        return true;
    }
    arr.children_iter().any(contains_scalar_fn)
}

struct NonScalarFn;

impl Matcher for NonScalarFn {
    type Match<'a> = &'a ArrayRef;

    #[inline]
    fn matches(array: &ArrayRef) -> bool {
        !array.is::<AnyScalarFn>()
    }

    #[inline]
    fn try_match(array: &ArrayRef) -> Option<Self::Match<'_>> {
        (!array.is::<AnyScalarFn>()).then_some(array)
    }
}

/// Resolve pending scalar operations while retaining structural encodings.
pub fn execute_projected_array(
    arr: ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    execute_with(arr, ctx, &mut Evaluated::new)
}

/// Keep the expression alive alongside its physical result. Equality
/// compares the full operation tree and the identities of its buffers.
#[derive(Clone)]
pub struct Evaluated(ArrayRef, ArrayRef);

impl Evaluated {
    pub fn new(expr: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Self> {
        Ok(Self(expr.clone(), execute_projected_array(expr.clone(), ctx)?))
    }
    pub fn matches(&self, expr: &ArrayRef) -> bool {
        self.0.array_eq(expr, EqMode::Ptr)
    }
    pub fn result(&self) -> &ArrayRef { &self.1 }
}

/// Only the values of an encoding can outlive an individual row slice.
pub fn execute_with(
    arr: ArrayRef,
    ctx: &mut ExecutionCtx,
    values: &mut dyn FnMut(&ArrayRef, &mut ExecutionCtx) -> VortexResult<Evaluated>,
) -> VortexResult<ArrayRef> {
    let arr = if arr.is::<AnyScalarFn>() {
        // When `ListTransform` wraps a child `ScalarFn` (e.g. `GetItem("lineitem_data", batch)`),
        // evaluate that child to a non-`ScalarFn` array first so `ListTransform::execute` sees
        // `ListArray` directly (`try_downcast::<List>()` == `Ok`) instead of falling back to
        // `execute::<ListViewArray>()`, and stop execution at `NonScalarFn` rather than `Columnar`
        // (`AnyCanonical`) so `ListArray` is not eagerly converted into `ListViewArray`.
        let stepped = if let Some(sf) = arr.as_opt::<ScalarFn>()
            && sf.scalar_fn().is::<ListTransform>()
            && sf.child_count() == 1
            && sf.child_at(0).is::<AnyScalarFn>()
        {
            let child0 = execute_with(sf.child_at(0).clone(), ctx, values)?;
            let fn_ref = sf.scalar_fn().clone();
            Some(ScalarFnArray::try_new(fn_ref, vec![child0])?.into_array())
        } else {
            None
        };
        stepped.unwrap_or(arr).execute_until::<NonScalarFn>(ctx)?
    } else {
        arr
    };
    if !contains_scalar_fn(&arr) {
        return Ok(arr);
    }
    let encoded = arr.is::<Dict>() || arr.is::<RunEnd>() || arr.is::<ListView>();
    if !encoded && !arr.is::<Struct>() && !arr.is::<List>() && !arr.is::<FixedSizeList>() {
        return Ok(arr.execute::<Canonical>(ctx)?.into_array());
    }
    let mut slots = arr.slots().to_vec();
    for child in slots.iter_mut().flatten().filter(|c| contains_scalar_fn(c)) {
        *child = if encoded {
            let result = values(child, ctx)?;
            vortex_error::vortex_ensure!(result.matches(child), "wrong encoded child");
            result.1
        } else {
            execute_with(child.clone(), ctx, values)?
        };
    }
    // SAFETY: resolving delayed scalar functions preserves each slot's
    // logical values, length, type and presence, hence the parent statistics.
    unsafe { arr.with_slots(slots.into()) }
}

pub(crate) fn expr_contains_row_idx(expr: &BoundExpression) -> bool {
    if expr
        .as_scalar()
        .is_some_and(|sf| sf.id().as_ref() == "vortex.row_idx")
    {
        return true;
    }
    expr.children().iter().any(expr_contains_row_idx)
}

pub(crate) fn apply_bound_with_row_idx(
    expr: &BoundExpression,
    decoded: &ArrayRef,
    row_ids: &ArrayRef,
) -> VortexResult<ArrayRef> {
    if expr
        .as_scalar()
        .is_some_and(|sf| sf.id().as_ref() == "vortex.row_idx")
    {
        return Ok(row_ids.clone());
    }
    if !expr_contains_row_idx(expr) {
        return decoded.clone().apply_bound(expr);
    }
    if let Some(sf) = expr.as_scalar() {
        let mut children = Vec::with_capacity(expr.children().len());
        for child in expr.children() {
            children.push(apply_bound_with_row_idx(child, decoded, row_ids)?);
        }
        return Ok(ScalarFnArray::try_new(sf.clone(), children)?.into_array());
    }
    decoded.clone().apply_bound(expr)
}

