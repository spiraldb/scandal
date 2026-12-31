//! Evaluate a projected array for either scan engine, preserving encoded children.

use vortex_array::TypedArrayRef;
use vortex_array::arrays::ListViewArray;
use vortex_array::arrays::dict::DictSlots;
use vortex_array::arrays::listview::{ListViewArraySlotsExt, ListViewRebuildMode, ListViewSlots};
use vortex_array::arrays::runend::RunEndSlots;
use vortex_array::arrays::scalar_fn::{AnyScalarFn, ScalarFnArrayExt};
use vortex_array::arrays::{
    Dict, FixedSizeList, List, ListView, RunEnd, ScalarFn, ScalarFnArray, Struct,
};
use vortex_array::expr::BoundExpression;
use vortex_array::matcher::Matcher;
use vortex_array::{ArrayEq, ArrayRef, ArraySlots, Canonical, EqMode, ExecutionCtx, IntoArray};
use vortex_error::{VortexError, VortexResult};
use vortex_expr::ArrayExprExt;
use vortex_functions::list_transform::ListTransform;

pub(crate) fn contains_scalar_fn(arr: &ArrayRef) -> bool {
    arr.is::<AnyScalarFn>() || arr.children_iter().any(contains_scalar_fn)
}

pub(crate) trait EvaluationError: From<VortexError> {
    fn parked(&self) -> bool;
}
impl EvaluationError for VortexError {
    fn parked(&self) -> bool {
        false
    }
}
impl EvaluationError for Option<VortexError> {
    fn parked(&self) -> bool {
        self.is_none()
    }
}

struct NonScalarFn;

impl Matcher for NonScalarFn {
    type Match<'a> = &'a ArrayRef;

    fn try_match(array: &ArrayRef) -> Option<Self::Match<'_>> {
        (!array.is::<AnyScalarFn>()).then_some(array)
    }
}

/// Resolve pending scalar operations while retaining structural encodings.
pub fn execute_projected_array(arr: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    execute_with(arr, ctx, &mut Evaluated::new)
}

/// Keep the expression alive alongside its physical result. Equality
/// compares the full operation tree and the identities of its buffers.
#[derive(Clone)]
pub struct Evaluated(ArrayRef, ArrayRef);

impl Evaluated {
    pub fn new(expr: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Self> {
        Ok(Self(
            expr.clone(),
            execute_projected_array(expr.clone(), ctx)?,
        ))
    }
    pub fn matches(&self, expr: &ArrayRef) -> bool {
        self.0.array_eq(expr, EqMode::Ptr)
    }
    pub fn result(&self) -> &ArrayRef {
        &self.1
    }
}

/// A value provider may stop evaluation for its own reason, such as
/// waiting for memory, in addition to propagating expression errors.
pub(crate) type Values<'a, E> =
    dyn FnMut(&ArrayRef, &mut ExecutionCtx) -> Result<Evaluated, E> + 'a;

/// Only the values of an encoding can outlive an individual row slice.
pub fn execute_with<E: EvaluationError>(
    arr: ArrayRef,
    ctx: &mut ExecutionCtx,
    values: &mut Values<'_, E>,
) -> Result<ArrayRef, E> {
    let arr = if arr.is::<AnyScalarFn>() {
        // Give ListTransform the actual list before it chooses its layout.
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
    let stored = if arr.is::<Dict>() {
        Some(DictSlots::VALUES)
    } else if arr.is::<RunEnd>() {
        Some(RunEndSlots::VALUES)
    } else if arr.is::<ListView>() {
        Some(ListViewSlots::ELEMENTS)
    } else {
        None
    };
    if stored.is_none() && !arr.is::<Struct>() && !arr.is::<List>() && !arr.is::<FixedSizeList>() {
        return Ok(arr.execute::<Canonical>(ctx)?.into_array());
    }
    let mut slots: ArraySlots = arr.slots().iter().cloned().collect();
    for (index, slot) in slots.iter_mut().enumerate() {
        let Some(child) = slot.as_mut().filter(|c| contains_scalar_fn(c)) else {
            continue;
        };
        let result = if stored.is_some() && child.is::<AnyScalarFn>() {
            match values(child, ctx) {
                Ok(result) if result.matches(child) => Ok(result.1),
                Ok(_) => return Err(vortex_error::vortex_err!("wrong encoded child").into()),
                Err(error) => Err(error),
            }
        } else {
            execute_with(child.clone(), ctx, values)
        };
        // A failed stored value may be unreachable in this slice. Only
        // the selected evaluation determines which error the query sees.
        *child = match result {
            Ok(array) => array,
            Err(error) if stored == Some(index) && !error.parked() => {
                return selected(arr, ctx, values);
            }
            Err(error) => return Err(error),
        };
    }
    // SAFETY: resolving delayed scalar functions preserves each slot's
    // logical values, length, type and presence, hence the parent statistics.
    unsafe { arr.with_slots(slots) }.map_err(E::from)
}

fn selected<E: EvaluationError>(
    arr: ArrayRef,
    ctx: &mut ExecutionCtx,
    values: &mut Values<'_, E>,
) -> Result<ArrayRef, E> {
    if let Some(view) = arr.as_opt::<ListView>() {
        // Recreate without the contiguous-layout hint so even a slice
        // gathers its elements through dictionary codes.
        let selected = ListViewArray::try_new(
            view.elements().clone(),
            view.offsets().clone(),
            view.sizes().clone(),
            arr.validity()?,
            ctx,
        )?
        .rebuild(ListViewRebuildMode::MakeExactWithEmptyNulls, ctx)?;
        let elements = selected
            .elements()
            .clone()
            .execute::<Canonical>(ctx)?
            .into_array();
        let elements = execute_with(elements, ctx, values)?;
        return Ok(ListViewArray::try_new(
            elements,
            selected.offsets().clone(),
            selected.sizes().clone(),
            selected.validity()?,
            ctx,
        )?
        .into_array());
    }
    let dict = if let Some(runs) = arr.as_opt::<RunEnd>() {
        TypedArrayRef::to_owned(&runs).to_dict(ctx)?.into_array()
    } else {
        arr
    };
    execute_with(dict.execute::<Canonical>(ctx)?.into_array(), ctx, values)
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
