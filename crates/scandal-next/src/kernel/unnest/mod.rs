//! Expand a decoded list, keeping repeated parent values encoded as runs.
mod filter;
mod offsets;
mod output;

use std::ops::Range;

use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::fixed_size_list::{FixedSizeListArrayExt, FixedSizeListArraySlotsExt};
use vortex_array::arrays::list::ListArraySlotsExt;
use vortex_array::arrays::listview::ListViewArraySlotsExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray, PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, Field};
use vortex_array::expr::BoundExpression;
use vortex_array::matcher::Matcher;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBuffer, BufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::ArrayExprExt;

use crate::compile::{CompiledUnnest, ScanProgram, apply_bound_rebound};
use crate::kernel::project::apply_bound_with_row_idx;
mod spans;
use spans::ListSelection;
use crate::kernel::RowSet;
pub(crate) use filter::materialize_filter_preserving_encodings;
pub(crate) use offsets::{
    ParentListEntry, UnnestFinalPlan, UnnestOffsetsPlan, build_unnest_final_plan,
};


pub(crate) trait Evaluation {
    fn program(&self) -> &ScanProgram;
    fn row_indices(&self, start: u64, rows: &RowSet) -> VortexResult<ArrayRef>;
    fn project(
        &self,
        expr: &BoundExpression,
        input: &ArrayRef,
        ids: Option<&ArrayRef>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef>;
}

impl Evaluation for ScanProgram {
    fn program(&self) -> &ScanProgram {
        self
    }
    fn row_indices(&self, start: u64, rows: &RowSet) -> VortexResult<ArrayRef> {
        if let Some(bounds) = rows.bounds() {
            start.checked_add(bounds.end - 1).ok_or_else(|| vortex_err!("row index overflow"))?;
        }
        let mut ids = BufferMut::<u64>::with_capacity(usize::try_from(rows.len())?);
        rows.visit_runs(|run| ids.extend(run.map(|row| start + row)));
        Ok(PrimitiveArray::new(ids.freeze(), Validity::NonNullable).into_array())
    }
    fn project(
        &self,
        expr: &BoundExpression,
        input: &ArrayRef,
        ids: Option<&ArrayRef>,
        _: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        match ids {
            Some(ids) => apply_bound_with_row_idx(expr, input, ids),
            None => input.clone().apply_bound(expr),
        }
    }
}

impl ScanProgram {
    /// Expand a batch whose rows are packed in the order of their parent addresses.
    pub fn unnest_decoded(
        &self,
        decoded: ArrayRef,
        rows: &RowSet,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        if rows.len() != decoded.len() as u64 {
            vortex_bail!("UNNEST parent count mismatch")
        }
        execute_unnest_on_decoded_batch(decoded, rows, 0, self, ctx)
    }
}

/// Evaluates `elem_conjuncts` against a 1-row `NULL` element of `elem_dtype`.
///
/// Returns `Ok(true)` iff a synthesized `NULL` element row satisfies all `elem_conjuncts`
/// (e.g. `elem IS NULL`), or `Ok(false)` when `element_filter` rejects `NULL`.
pub(crate) fn synth_null_passes_elem_filter(
    elem_dtype: &DType,
    elem_conjuncts: &[BoundExpression],
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<bool> {
    if elem_conjuncts.is_empty() {
        return Ok(true);
    }
    let null_elem = ConstantArray::new(Scalar::null(elem_dtype.as_nullable()), 1).into_array();
    for conj in elem_conjuncts {
        let live_eval = ScanProgram::snapshot_dynamic_expr(conj);
        let mask = apply_bound_rebound(null_elem.clone(), &live_eval)?
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx)?;
        if mask.true_count() == 0 {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Apply predicates only to referenced children. Keep the packed values and
/// their physical positions in lockstep as each conjunct narrows the selection.
pub(crate) fn filter_elements(
    mut cur_elem_rows: RowSet,
    mut elem_arr: ArrayRef,
    cu: &CompiledUnnest,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<(RowSet, ArrayRef)> {
    let has_dynamic = cu.updates().next().is_some();
    for conj in &cu.elem_conjuncts {
        let len = elem_arr.len();
        if len == 0 {
            return Ok((RowSet::empty(), elem_arr));
        }
        let mask = if has_dynamic {
            let live_eval = ScanProgram::snapshot_dynamic_expr(conj);
            apply_bound_rebound(elem_arr.clone(), &live_eval)?
                .execute::<BoolArray>(exec_ctx)?
                .to_mask_fill_null_false(exec_ctx)?
        } else {
            apply_bound_rebound(elem_arr.clone(), conj)?
                .execute::<BoolArray>(exec_ctx)?
                .to_mask_fill_null_false(exec_ctx)?
        };
        let surv = mask.true_count();
        if surv == 0 {
            return Ok((RowSet::empty(), elem_arr));
        }
        if surv < len {
            elem_arr = elem_arr.filter(mask.clone())?;
            cur_elem_rows = cur_elem_rows.try_intersect_by_rank(&mask)?;
        }
    }

    Ok((cur_elem_rows, elem_arr))
}

struct NonLazyListLike;

impl Matcher for NonLazyListLike {
    type Match<'a> = &'a ArrayRef;

    #[inline]
    fn matches(array: &ArrayRef) -> bool {
        array.is::<vortex_array::arrays::List>()
            || array.is::<vortex_array::arrays::ListView>()
            || array.is::<vortex_array::arrays::FixedSizeList>()
    }

    #[inline]
    fn try_match(array: &ArrayRef) -> Option<Self::Match<'_>> {
        Self::matches(array).then_some(array)
    }
}

/// Executes `Emit::Unnest` over an already-decoded parent batch `decoded` (handling `ListArray`,
/// out-of-order / overlapping `ListViewArray`, and `FixedSizeListArray`, while still emitting
/// repeated parent columns as `RunEndArray`).
pub(crate) fn execute_unnest_on_decoded_batch(
    decoded: ArrayRef,
    parent_rows: &RowSet,
    parent_start: u64,
    snapshot: &impl Evaluation,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    let (Some(spec), Some(cu)) = (
        snapshot.program().unnest_spec(),
        snapshot.program().compiled_unnest(),
    ) else {
        vortex_bail!(
            "Internal error: execute_unnest_on_decoded_batch called on non-Unnest ScanProgram"
        );
    };

    let m = decoded.len();
    if m == 0 {
        return Ok(None);
    }

    let (list_arr, ancestor_valid_bits) =
        extract_list_array_and_ancestor_validity(&decoded, spec.list_path.parts(), exec_ctx)?;
    let list_resolved = if NonLazyListLike::matches(&list_arr) {
        list_arr
    } else {
        list_arr.execute_until::<NonLazyListLike>(exec_ctx)?
    };

    // Decoded metadata is packed even when physical parent rows have gaps.
    let list_valid = list_resolved.validity()?.execute_mask(m, exec_ctx)?;
    let validity = match &ancestor_valid_bits {
        Some(ancestors) => Some(ancestors & &list_valid.to_bit_buffer()),
        None => (!list_valid.all_true()).then(|| list_valid.to_bit_buffer()),
    };
    let mut entries = Vec::with_capacity(m);
    let mut push = |_: u64, span: Option<Range<u64>>| {
        entries.push(ParentListEntry::new(span, spec, || 0));
    };
    let elements = if let Some(fsl) = list_resolved.as_opt::<vortex_array::arrays::FixedSizeList>()
    {
        let width = u64::from(fsl.list_size());
        for i in 0..m {
            let start = i as u64 * width;
            push(
                i as u64,
                validity
                    .as_ref()
                    .is_none_or(|v| v.value(i))
                    .then_some(start..start + width),
            );
        }
        fsl.elements()
    } else {
        let (elements, offsets, sizes) =
            if let Some(list) = list_resolved.as_opt::<vortex_array::arrays::List>() {
                (list.elements(), list.offsets(), None)
            } else if let Some(view) = list_resolved.as_opt::<vortex_array::arrays::ListView>() {
                (view.elements(), view.offsets(), Some(view.sizes()))
            } else {
                vortex_bail!(
                    "Expected list at {}, got {}",
                    spec.list_path,
                    list_resolved.encoding_id()
                );
            };
        ListSelection {
            parents: RowSet::from_range(0..m as u64),
            offsets: RowSet::from_range(0..offsets.len() as u64),
        }
        .for_each_span(
            offsets,
            sizes,
            validity.as_ref(),
            elements.len() as u64,
            exec_ctx,
            push,
        )?;
        elements
    };
    let mut ordinals = Vec::with_capacity(m);
    parent_rows.visit_runs(|run| ordinals.extend(run));
    let offsets = UnnestOffsetsPlan::from_entries(ordinals, entries);

    let keep_synth_nulls = offsets.has_any_synth_null
        && synth_null_passes_elem_filter(elements.dtype(), &cu.elem_conjuncts, exec_ctx)?;
    let rows = &offsets.raw_elem_rows;
    let project = !cu.masks.elem_project_masks.is_empty();
    let (rows, selected) = if rows.is_empty() || (!project && cu.elem_conjuncts.is_empty()) {
        (rows.clone(), None)
    } else {
        let selected = select_elements(elements, rows)?;
        let (rows, filtered) = filter_elements(rows.clone(), selected, cu, exec_ctx)?;
        let selected = if project && !rows.is_empty() {
            Some(materialize_filter_preserving_encodings(filtered, exec_ctx)?)
        } else {
            None
        };
        (rows, selected)
    };
    let Some(plan) = build_unnest_final_plan(&offsets, rows, keep_synth_nulls, cu)? else {
        return Ok(None);
    };
    let element = project
        .then(|| plan.assemble_elements(selected, elements.dtype(), spec, exec_ctx))
        .transpose()?;

    // With no projected siblings the decoded path still owns the validity
    // of nullable structs along the list path.
    let need_ancestors =
        keep_synth_nulls && ancestor_valid_bits.is_some() && cu.masks.virtual_input.is_some();
    let parent = if cu.masks.parent_masks.is_empty() && !need_ancestors {
        None
    } else if plan.surviving_parent_rows.len() == parent_rows.len() {
        Some(decoded)
    } else {
        let mask = parent_rows.subset_positional_mask(&plan.surviving_parent_rows);
        Some(materialize_filter_preserving_encodings(
            decoded.filter(mask)?,
            exec_ctx,
        )?)
    };
    plan.finish(parent, element, parent_start, snapshot, exec_ctx)
}

/// Compact the physical union before filtering or replaying list views.
/// Bound sparse selection storage by the smaller of the index and mask sizes.
fn select_elements(elements: &ArrayRef, rows: &RowSet) -> VortexResult<ArrayRef> {
    let span = rows
        .bounds()
        .ok_or_else(|| vortex_err!("Missing UNNEST elements"))?;
    let width = span.end - span.start;
    if width == rows.len() {
        return elements.slice(span.start as usize..span.end as usize);
    }
    if rows.len() <= width / u64::from(u64::BITS) {
        let mut indices = BufferMut::with_capacity(rows.len() as usize);
        rows.visit_runs(|run| indices.extend(run));
        return elements
            .take(PrimitiveArray::new(indices.freeze(), Validity::NonNullable).into_array());
    }
    let mask = rows
        .slice_to_mask(span.clone())
        .ok_or_else(|| vortex_err!("Missing UNNEST selection"))?;
    elements
        .slice(span.start as usize..span.end as usize)?
        .filter(mask)
}

fn extract_list_array_and_ancestor_validity(
    root: &ArrayRef,
    parts: &[Field],
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<(ArrayRef, Option<BitBuffer>)> {
    let mut cur = root.clone();
    let mut valid_bits: Option<BitBuffer> = None;
    let m = root.len();

    for part in parts {
        let Field::Name(fname) = part else {
            vortex_bail!("UnnestSpec list_path must consist of Field::Name steps");
        };
        let st = cur.execute::<StructArray>(exec_ctx)?;
        let st_mask = st.validity()?.execute_mask(m, exec_ctx)?;
        if !st_mask.all_true() {
            let b = st_mask.to_bit_buffer();
            valid_bits = Some(match valid_bits {
                Some(prev) => &prev & &b,
                None => b,
            });
        }
        cur = st.unmasked_field_by_name(fname)?.clone();
    }
    Ok((cur, valid_bits))
}
