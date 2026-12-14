//! Project packed fields without decoding retained columns or remapping list elements.

use vortex_array::arrays::fixed_size_list::{FixedSizeListArrayExt, FixedSizeListArraySlotsExt};
use vortex_array::arrays::list::{ListArrayExt, ListArraySlotsExt};
use vortex_array::arrays::listview::{ListViewArrayExt, ListViewArraySlotsExt};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{
    FixedSizeListArray, List, ListArray, ListView, ListViewArray, StructArray,
};
use vortex_array::dtype::DType;
use vortex_array::matcher::Matcher;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail};

use super::{FieldMask, FieldMaskOps};

#[cfg(test)]
mod tests;

/// A lazy slice can resolve to either representation. Stop at the first
/// one that exposes its elements, preserving the original offset encoding.
struct MaterializedList;

impl Matcher for MaterializedList {
    type Match<'a> = ();

    fn try_match(array: &ArrayRef) -> Option<()> {
        (array.is::<List>() || array.is::<ListView>()).then_some(())
    }
}

impl FieldMaskOps {
    /// FieldSource uses named paths even when a sorted driver starts from
    /// ordinals. A duplicate would silently redirect a key or payload slot.
    pub(crate) fn check_names(dtype: &DType) -> VortexResult<()> {
        if let DType::Struct(fields, _) = dtype {
            for (ordinal, name) in fields.names().iter().enumerate() {
                if fields.find(name) != Some(ordinal) {
                    vortex_bail!("ambiguous physical field {name}");
                }
            }
        }
        Ok(())
    }

    /// Packed and shredded partitions must agree before concatenation. Only a
    /// root struct has positional column slots that must keep their ordinals.
    pub(crate) fn project_leaf(
        array: ArrayRef,
        masks: &[FieldMask],
        is_root: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        match array.dtype() {
            DType::Struct(..) if !is_root => {}
            // ListTransform in the expression compiler supports variable
            // lists only. Keep fixed-size children at the bound schema.
            DType::List(..) => {}
            _ => return Ok(array),
        }
        if masks.iter().any(FieldMask::matches_all) {
            return Ok(array);
        }
        let dtype = Self::project_dtype(array.dtype(), masks);
        Self::project_struct(array, &dtype, ctx)
    }

    /// Project struct fields through any list layers. Every recursive step
    /// keeps the same number and order of rows, including those under nulls.
    pub(crate) fn project_struct(
        cached: ArrayRef,
        projected_dtype: &DType,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        Self::project_array(cached, projected_dtype, false, ctx)
    }

    /// Positional output has no bound ListTransform expression to preserve.
    pub(crate) fn project_array(
        cached: ArrayRef,
        projected_dtype: &DType,
        positional: bool,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        if cached.dtype() == projected_dtype {
            return Ok(cached);
        }
        let want_sf = match projected_dtype {
            DType::Struct(fields, _) => fields,
            DType::FixedSizeList(elem, _, _) if positional => {
                let list = cached.execute::<FixedSizeListArray>(ctx)?;
                let elements = Self::project_array(list.elements().clone(), elem, positional, ctx)?;
                return Ok(FixedSizeListArray::try_new(
                    elements,
                    list.list_size(),
                    list.fixed_size_list_validity(),
                    list.len(),
                )?
                .into_array());
            }
            DType::List(elem, _) => {
                let cached = cached.execute_until::<MaterializedList>(ctx)?;
                if let Some(list) = cached.as_opt::<List>() {
                    let elements =
                        Self::project_array(list.elements().clone(), elem, positional, ctx)?;
                    // SAFETY: Projection preserves element positions and length, so
                    // the original validated offsets and validity still apply.
                    return Ok(unsafe {
                        ListArray::new_unchecked(
                            elements,
                            list.offsets().clone(),
                            list.list_validity(),
                        )
                    }
                    .into_array());
                }
                let view = cached.execute::<ListViewArray>(ctx)?;
                let elements = Self::project_array(view.elements().clone(), elem, positional, ctx)?;
                // SAFETY: The intervals and element count are unchanged. This
                // also preserves the original guarantee about contiguous views.
                return Ok(unsafe {
                    let projected = ListViewArray::new_unchecked(
                        elements,
                        view.offsets().clone(),
                        view.sizes().clone(),
                        view.listview_validity(),
                    );
                    if view.is_zero_copy_to_list() {
                        projected.with_zero_copy_to_list(true)
                    } else {
                        projected
                    }
                }
                .into_array());
            }
            _ => return Ok(cached),
        };
        Self::check_names(cached.dtype())?;
        let st = cached.execute::<StructArray>(ctx)?;
        let mut fields = Vec::with_capacity(want_sf.nfields());
        for (idx, fname) in want_sf.names().iter().enumerate() {
            let f = st.unmasked_field_by_name(fname)?.clone();
            if let Some(want_ft) = want_sf.field_by_index(idx) {
                fields.push(Self::project_array(f, &want_ft, positional, ctx)?);
            } else {
                fields.push(f);
            }
        }
        Ok(StructArray::try_new(
            want_sf.names().clone(),
            fields,
            st.len(),
            st.struct_validity(),
        )?
        .into_array())
    }
}
