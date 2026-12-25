//! Evaluate a projected array for either scan engine, preserving encoded children.

use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::fixed_size_list::{FixedSizeListArrayExt, FixedSizeListArraySlotsExt};
use vortex_array::arrays::list::{ListArrayExt, ListArraySlotsExt};
use vortex_array::arrays::listview::{ListViewArrayExt, ListViewArraySlotsExt};
use vortex_array::arrays::runend::{RunEndArrayExt, RunEndArraySlotsExt};
use vortex_array::arrays::scalar_fn::{AnyScalarFn, ScalarFnArrayExt};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{
    Dict, DictArray, FixedSizeList, FixedSizeListArray, List, ListArray, ListView, ListViewArray,
    RunEnd, ScalarFn, ScalarFnArray, Struct, StructArray,
};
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
    arr.children().iter().any(contains_scalar_fn)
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
            let child0 = execute_projected_array(sf.child_at(0).clone(), ctx)?;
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
    if let Some(st) = arr.as_opt::<Struct>() {
        let nfields = st.struct_fields().nfields();
        let names = st.names().clone();
        let len = arr.len();
        let validity = st.struct_validity();
        let mut new_fields = Vec::with_capacity(nfields);
        for i in 0..nfields {
            new_fields.push(execute_projected_array(st.unmasked_field(i).clone(), ctx)?);
        }
        return Ok(StructArray::try_new(names, new_fields, len, validity)?.into_array());
    }
    if let Some(dict) = arr.as_opt::<Dict>() {
        let codes = execute_projected_array(dict.codes().clone(), ctx)?;
        let values = execute_projected_array(dict.values().clone(), ctx)?;
        return Ok(DictArray::try_new(codes, values)?.into_array());
    }
    if let Some(re) = arr.as_opt::<RunEnd>() {
        let ends = execute_projected_array(re.ends().clone(), ctx)?;
        let values = execute_projected_array(re.values().clone(), ctx)?;
        if ends.len() == re.ends().len() && values.len() == re.values().len() {
            // SAFETY: `ends`, `offset`, and `len` come from a valid `RunEndArray`, and `values.len()`
            // is preserved by element-wise projection.
            return Ok(
                unsafe { RunEnd::new_unchecked(ends, values, re.offset(), re.len()) }.into_array(),
            );
        }
        return RunEnd::try_new(ends, values, ctx).map(IntoArray::into_array);
    }
    if let Some(list) = arr.as_opt::<List>() {
        let elements = execute_projected_array(list.elements().clone(), ctx)?;
        let offsets = execute_projected_array(list.offsets().clone(), ctx)?;
        let validity = list.list_validity();
        if ArrayRef::ptr_eq(&offsets, list.offsets()) && elements.len() == list.elements().len() {
            // SAFETY: `offsets` and `validity` come from a valid `ListArray`, and `elements.len()`
            // is preserved by element-wise projection.
            return Ok(
                unsafe { ListArray::new_unchecked(elements, offsets, validity) }.into_array(),
            );
        }
        return Ok(ListArray::try_new(elements, offsets, validity, ctx)?.into_array());
    }
    if let Some(view) = arr.as_opt::<ListView>() {
        let elements = execute_projected_array(view.elements().clone(), ctx)?;
        let offsets = execute_projected_array(view.offsets().clone(), ctx)?;
        let sizes = execute_projected_array(view.sizes().clone(), ctx)?;
        let validity = view.listview_validity();
        let zctl = view.is_zero_copy_to_list();
        if ArrayRef::ptr_eq(&offsets, view.offsets())
            && ArrayRef::ptr_eq(&sizes, view.sizes())
            && elements.len() == view.elements().len()
        {
            // SAFETY: `offsets`, `sizes`, `validity`, and `is_zero_copy_to_list` come from a
            // valid `ListViewArray`, and `elements.len()` is preserved.
            return Ok(unsafe {
                ListViewArray::new_unchecked(elements, offsets, sizes, validity)
                    .with_zero_copy_to_list(zctl)
            }
            .into_array());
        }
        return Ok(ListViewArray::try_new(elements, offsets, sizes, validity, ctx)?.into_array());
    }
    if let Some(fsl) = arr.as_opt::<FixedSizeList>() {
        let elements = execute_projected_array(fsl.elements().clone(), ctx)?;
        let list_size = fsl.list_size();
        let validity = fsl.fixed_size_list_validity();
        let len = arr.len();
        return Ok(FixedSizeListArray::try_new(elements, list_size, validity, len)?.into_array());
    }
    Ok(arr.execute::<Canonical>(ctx)?.into_array())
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

